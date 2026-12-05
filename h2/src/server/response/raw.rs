use crate::{
    ServerRole,
    conn::{event, machine, machine::streams},
    frame::numbers,
    server::{
        app,
        response::Head,
        task::{
            self,
            input::{reject, write},
            response,
            timers::Transitions,
        },
    },
    stream,
};
use o3::{
    buffer::{
        hold, resident, segments,
        storage::{NonEmpty, Shared},
    },
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::credit,
    deadline::timeline::Transition,
    life::{self, exchange, owners},
    manifold::{
        schedule::{self, ControlTurn, Records, Vacancy},
        stream::Boundary,
        task::response::State,
    },
};
use sark_http::{
    field::{self, metadata::section::rules},
    owner::{self, cause},
    payload::response::{dispatch::chunk, status::Code},
};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ptr::{self, NonNull},
    slice,
};

#[doc(hidden)]
#[repr(u8)]
pub enum Pending<'d> {
    Empty = 0,
    Inline(Inline) = INLINE_TAG,
    Retained(segments::raw::Data<'d, (), Infallible>) = 2,
}

impl<'d> Pending<'d> {
    pub(super) const fn empty() -> Self {
        Self::Empty
    }

    pub(in crate::server) fn single(body: NonEmpty<Shared<resident::State<'d>>>) -> Self {
        Self::Retained(segments::raw::Data::from(body))
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Retained(body) => body.len().get(),
            Self::Inline(body) => body.len(),
            Self::Empty => 0,
        }
    }

    #[doc(hidden)]
    pub fn retention(&self) -> hold::Charge {
        match self {
            Self::Retained(body) => body.charge(),
            Self::Inline(body) => hold::Charge::from_commit(body.len(), 0, 0),
            Self::Empty => hold::Charge::default(),
        }
    }

    /// # Safety
    /// The caller exclusively owns this original Empty pending value.
    pub unsafe fn spare(&mut self) -> &mut [MaybeUninit<u8>; Inline::CAPACITY] {
        let value = ptr::from_mut(self).cast::<InlineLayout>();
        unsafe { &mut *ptr::addr_of_mut!((*value).value.bytes) }
    }

    /// # Safety
    /// The same Empty value contains the initialized prefix admitted by its Slice.
    pub unsafe fn commit(&mut self, extent: usize) {
        if extent != 0 {
            let value = ptr::from_mut(self).cast::<InlineLayout>();
            unsafe {
                ptr::addr_of_mut!((*value).value.extent).write(extent as u8);
                ptr::addr_of_mut!((*value).value.sent).write(0);
                ptr::addr_of_mut!((*value).tag).write(INLINE_TAG);
            }
        }
    }

    pub fn release<O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        conn: &mut machine::Connection<
            'd,
            crate::ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) where
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key>,
    {
        retire::<_, _, _, _, LOCAL, CLOSED>(conn, owner, key, mode, code);
        let charge = if M::ENABLED {
            input.retention()
        } else {
            hold::Charge::default()
        };
        drop(input);
        if M::ENABLED {
            owners::Projection::new(mode).apply(owner::Effect::new(
                exchange::Id::new(owner, key),
                charge,
                owner::Change::StagingReleased(if CLOSED {
                    cause::Staging::Closed
                } else {
                    cause::Staging::Reset
                }),
            ));
        }
    }
}

#[repr(C)]
pub struct Inline {
    _align: [usize; 0],
    bytes: [MaybeUninit<u8>; Inline::CAPACITY],
    extent: u8,
    sent: u8,
}

impl Inline {
    pub(in crate::server::response) const CAPACITY: usize =
        size_of::<Shared<resident::State<'_>>>() - size_of::<usize>() - 2 * size_of::<u8>();

    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: encoding initialized exactly the prefix through extent;
        // admitted transmission advances sent only within that owned prefix.
        unsafe {
            slice::from_raw_parts(
                self.bytes.as_ptr().add(usize::from(self.sent)).cast(),
                self.len(),
            )
        }
    }

    pub(crate) fn len(&self) -> usize {
        usize::from(self.extent.wrapping_sub(self.sent))
    }

    pub(crate) fn advance(&mut self, written: usize) {
        self.sent = self.sent.wrapping_add(written as u8);
    }
}

const _: () = {
    assert!(Inline::CAPACITY > 0);
    assert!(Inline::CAPACITY <= u8::MAX as usize);
    assert!(size_of::<Inline>() + size_of::<usize>() == size_of::<Shared<resident::State<'_>>>());
    assert!(align_of::<Inline>() == align_of::<usize>());
};

const INLINE_TAG: u8 = 1;

#[repr(C)]
struct InlineLayout {
    tag: u8,
    value: Inline,
}

const _: () = {
    assert!(size_of::<Pending<'_>>() >= size_of::<InlineLayout>());
    assert!(align_of::<Pending<'_>>() >= align_of::<InlineLayout>());
};

#[repr(C)]
#[doc(hidden)]
pub struct HeadLayout<'d, T> {
    pub(in crate::server) tag: T,
    pub head: Head<'d>,
}

#[repr(C)]
#[doc(hidden)]
pub struct BodyLayout<'d, T, S = State> {
    pub(in crate::server) tag: T,
    pub pending: Pending<'d>,
    pub(in crate::server) state: S,
}

impl<'d, T: Copy> HeadLayout<'d, T> {
    /// # Safety
    /// The original value contains this exact selected Head layout.
    pub unsafe fn head<I>(value: NonNull<I>) -> NonNull<Head<'d>> {
        unsafe { value.byte_add(mem::offset_of!(Self, head)).cast() }
    }
}

impl<'d, T: Copy> BodyLayout<'d, T> {
    /// # Safety
    /// The original vacant input admits this complete Body layout and tag.
    pub(in crate::server) unsafe fn chunk<I, K: Copy, M>(
        target: NonNull<I>,
        tag: T,
        source: chunk::Chunk<'d>,
    ) -> hold::Charge
    where
        M: life::Mode<K, stream::Key>,
    {
        let body = target.cast::<Self>().as_ptr();
        unsafe {
            ptr::addr_of_mut!((*body).pending).write(Pending::single(source.into_owner()));
            ptr::addr_of_mut!((*body).state).write(State::Streaming);
            ptr::addr_of_mut!((*body).tag).write(tag);
        }
        if M::ENABLED {
            unsafe { (*body).pending.retention() }
        } else {
            hold::Charge::default()
        }
    }
}

#[repr(C)]
pub struct Status<Tag> {
    pub tag: Tag,
    pub code: Code,
}

impl<Tag: Copy> Status<Tag> {
    pub(in crate::server) unsafe fn install<
        'd,
        I,
        C: Copy,
        F,
        E,
        M,
        const N: usize,
        const TASK: bool,
    >(
        mut root: Vacancy<'_, stream::Key, I, N>,
        tag: Tag,
        code: Code,
        carrier: &machine::Connection<
            'd,
            ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        limit: usize,
        mode: &mut M,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(mem::size_of::<I>() >= mem::size_of::<Self>());
            assert!(mem::align_of::<I>() >= mem::align_of::<Self>());
        }
        let blocked = carrier.queued() >= limit;
        let key = root.key();
        let pointer = root.as_mut_ptr().cast::<u8>();
        unsafe {
            pointer
                .byte_add(mem::offset_of!(Self, code))
                .cast::<Code>()
                .as_ptr()
                .write(code);
            pointer.cast::<Tag>().as_ptr().write(tag);
        }
        let mut entry = unsafe { root.assume_init() };
        entry.move_to_back(if blocked {
            Index::<N>::at::<4>()
        } else {
            Index::<N>::at::<0>()
        });
        if TASK {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, key, Transition::ResponseReady);
            }
        }
    }

    pub unsafe fn queue<'d, I, C: Copy, F, E, M, const N: usize, const TASK: bool>(
        requests: &mut Records<stream::Key, I, N>,
        carrier: &machine::Connection<
            'd,
            ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        key: stream::Key,
        limit: usize,
        code: Code,
        tag: Tag,
        mode: &mut M,
    ) -> Result<(), numbers::ErrorCode>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        let (root, ()) = requests
            .try_vacant(key, ())
            .map_err(reject::raw::rejected)?;
        unsafe { Self::install::<_, C, _, _, _, N, TASK>(root, tag, code, carrier, limit, mode) };
        Ok(())
    }

    /// # Safety
    /// This exact selected row contains only the Copy Status product.
    pub unsafe fn respond<'row, 'd, I, F, E, C: Copy, M, P, const N: usize, const TASK: bool>(
        row: entry::raw::Slot<'row, stream::Key, I, N, true>,
        code: Code,
        carrier: &mut machine::Connection<
            'd,
            ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<C, M, E, TASK>,
    {
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        let writer = match streams::Writer::new(carrier, key) {
            Ok(writer) => writer,
            Err(error) => {
                drop(row.into_uninit());
                let code = error.code();
                let error = report.failure(mode, call, error);
                reject::raw::close::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let prepared =
            match writer.prepare::<true, _>(field::Response::new(code, ()), Boundary::End) {
                Ok(prepared) => prepared,
                Err((_, error)) if error.is_pressure() => {
                    return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
                }
                Err((writer, error)) => {
                    drop(row.into_uninit());
                    let code = error.code();
                    let error = report.failure(mode, call, error);
                    report.retired(mode, owner, writer.reset::<E>(code));
                    if TASK {
                        call.retire(mode, life::Outcome::Rejected);
                    }
                    drop(error);
                    return ControlTurn::idle();
                }
            };
        unsafe {
            write::raw::commit::<_, _, _, _, _, _, _, N, true, false, TASK>(
                response::raw::Output::empty(row, life::Outcome::Rejected),
                prepared,
                None,
                owner,
                life::Outcome::Rejected,
                mode,
                report,
            )
        }
    }
}

pub(in crate::server) fn reported<
    C: Copy,
    M: life::Mode<C, stream::Key>,
    P: app::Response<exchange::Id<C, stream::Key>>,
>(
    owner: C,
    key: stream::Key,
    error: crate::conn::Error,
    mode: &mut M,
    report: &mut P,
) -> numbers::ErrorCode {
    let code = error.code();
    app::respond(mode, exchange::Id::new(owner, key), &error, report);
    code
}

pub(in crate::server) fn retire<'d, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    conn: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    owner: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    F: rules::Policy,
    E: event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    if LOCAL && !CLOSED {
        if let Some(write) = conn.streams().retire(key, code) {
            write.release(mode, owner, cause::Staging::Reset);
        }
    }
}

/// # Safety
/// entry and credit are disjoint fields of the same original Book; key is its key.
pub(in crate::server) unsafe fn entry<
    'd,
    I,
    C: Copy,
    F,
    M,
    const N: usize,
    const LOCAL: bool,
    const CLOSED: bool,
>(
    entry: schedule::Entry<'_, stream::Key, I, N>,
    credit: &mut credit::raw::Account,
    conn: &mut machine::Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    owner: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    I: task::raw::Incoming<'d>,
    F: rules::Policy,
    M: life::Mode<C, stream::Key>,
{
    credit.scope(|mut ledger| {
        let mut entry = mem::ManuallyDrop::new(entry);
        let mut input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
        let payload = NonNull::from(unsafe { input.as_mut_ptr().as_mut() }.get_mut());
        let metadata = input.as_mut_ptr();
        let input = unsafe { input.project(payload) };
        let vacant = unsafe { metadata.as_ptr().read() }.into_uninit();
        if let Err(error) = I::reset::<_, _, _, _, _, LOCAL, CLOSED>(
            input,
            &mut ledger,
            conn,
            owner,
            key,
            mode,
            code,
        ) {
            if CLOSED {
                M::diagnostic(mode, &error);
            } else if LOCAL {
                retire::<_, _, _, _, true, false>(conn, owner, key, mode, error.code());
            } else {
                conn.streams().cancel(key, error.code());
            }
        }
        drop(vacant);
    });
}
