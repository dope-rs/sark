use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr::{self, NonNull},
    slice,
};

use o3::{
    buffer::{
        hold, resident, segments,
        storage::{self, NonEmpty, Shared},
        write,
    },
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    duplex::{self, input, machine::FinishError},
    life::{self, exchange, owners, session},
    manifold::{
        schedule::{self, ControlTurn, DataTurn, Records, Runtime, Vacancy, WorkClass},
        stream::Boundary,
        task::response::{State, StreamSlot},
    },
};
use sark_http::{
    field::{self, Response, metadata::section::rules},
    owner::{self, cause},
    payload::{
        fixed, owned,
        response::{
            Body, Content, Destination,
            dispatch::{self, chunk},
            encoded, headers,
            status::{self, Code},
        },
    },
    request,
};

use crate::{
    ServerRole,
    conn::{self, Error, event, machine, machine::streams, outputs::headers::Encoded},
    frame::numbers,
    server::{
        self, app, payload,
        response::Head,
        task::{self, timers::Transitions},
    },
    stream,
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

#[repr(C)]
pub struct Duplex<'d, Tag, H, B> {
    pub tag: Tag,
    pub response: MaybeUninit<Head<'d>>,
    pub head: H,
    pub content_length: Option<usize>,
    pub body: B,
}

#[repr(C)]
pub struct DuplexState<Tag, I> {
    pub tag: Tag,
    pub input: I,
}

impl<'d, Tag: Copy, H> Duplex<'d, Tag, H, event::Buf<'d>> {
    pub unsafe fn receive<'row, I, C: Copy, F, M, const DATA: usize, const FINISHED: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let result = 'applied: {
            if FINISHED {
                for data in data {
                    data.discard();
                }
                break 'applied if DATA != 0 {
                    Err(numbers::ErrorCode::ProtocolError)
                } else {
                    Ok(())
                };
            }
            let product = unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>()
                    .as_ptr()
            };
            for data in data {
                if let Err(error) = unsafe { data.try_append(&mut product.body) } {
                    let (data, error) = error.into_parts();
                    M::diagnostic(mode, &error);
                    data.discard();
                    break 'applied Err(payload::Error::Segments(error).code());
                }
            }
            if matches!(boundary, Boundary::End) {
                product.tag = done_tag;
            }
            Ok(())
        };
        match result {
            Ok(()) => drop(row),
            Err(code) => {
                let mut vacant = row.into_uninit();
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>()
                        .as_ptr()
                        .drop_in_place()
                };
                retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    /// # Safety
    /// head and both tags are the parser-selected Duplex schema in I.
    pub unsafe fn start<I, F, Owner: Copy, M>(
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        key: stream::Key,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        carrier: &machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        let call = exchange::Id::new(owner, key);
        let requests: &mut Records<stream::Key, I, 9> = requests;
        let selected = requests.try_vacant(key, ());
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let (row, ()) = match selected {
            Ok(row) => row,
            Err(error) => {
                drop(head);
                return Err(Error::Incoming(error));
            }
        };
        unsafe {
            Self::initialize::<I, F, Owner, M, false>(
                row, head, length, boundary, tags, carrier, limits, mode,
            );
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// This selected pre-admission Duplex owns head/Buf and the complete Status destination.
    pub unsafe fn reject<'row, I, F, C: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        status: Code,
        code_tag: Tag,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<C, stream::Key>>,
    {
        const {
            assert!(size_of::<I>() >= size_of::<Status<Tag>>());
            assert!(align_of::<I>() >= align_of::<Status<Tag>>());
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let product = row
            .as_mut_ptr()
            .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>();
        let pointer = product.cast::<Status<Tag>>();
        unsafe {
            product.as_ptr().drop_in_place();
            pointer.as_ptr().write(Status {
                tag: code_tag,
                code: status,
            });
            Status::<Tag>::respond::<I, _, _, _, _, _, 9, true>(
                row, status, carrier, owner, mode, report,
            )
        }
    }

    pub(in crate::server) unsafe fn initialize<I, F, Owner: Copy, M, const GUARDED: bool>(
        mut row: Vacancy<'_, stream::Key, I, 9>,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        [open, finished]: [Tag; 2],
        carrier: &machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        limits: &server::Config,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(size_of::<I>() >= size_of::<Self>());
            assert!(align_of::<I>() >= align_of::<Self>());
        }
        let key = row.key();
        let pointer = row.as_mut_ptr().cast::<Self>().as_ptr();
        unsafe {
            ptr::addr_of_mut!((*pointer).head).write(head);
            ptr::addr_of_mut!((*pointer).content_length).write(length);
            ptr::addr_of_mut!((*pointer).body).write(event::Buf::new());
            ptr::addr_of_mut!((*pointer).tag).write(match boundary {
                Boundary::More => open,
                Boundary::End => finished,
            });
        }
        let mut row = unsafe { row.assume_init() };
        let lane = if GUARDED {
            Index::at::<8>()
        } else if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        };
        row.move_to_back(lane);
        if !GUARDED {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, key, Transition::ResponseReady);
            }
        }
    }
}

impl<'d, Tag: Copy, D: duplex::Session<'d>> DuplexState<Tag, input::State<'d, D, event::Buf<'d>>> {
    /// # Safety
    /// This is the selected live Duplex output and its original held stream.
    pub unsafe fn receive<'row, I, C: Copy, F, M, const DATA: usize, const HEAD: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
    ) where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        use duplex::input::PushError;
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let applied = 'applied: {
            let duplex = &mut unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>()
                    .as_ptr()
            }
            .input;
            for data in data {
                if let Err(error) = duplex.push(data, boundary) {
                    let code = match error {
                        PushError::Buffer(rejected) => {
                            let (data, error) = rejected.into_parts();
                            data.discard();
                            error.code()
                        }
                        PushError::Finished(data) => {
                            data.discard();
                            numbers::ErrorCode::ProtocolError
                        }
                        PushError::Finish { input: data, error } => {
                            data.discard();
                            finish(error)
                        }
                    };
                    break 'applied Err(code);
                }
            }
            if DATA == 0 {
                if let Err(error) = duplex.finish() {
                    break 'applied Err(finish(error));
                }
            }
            Ok(())
        };
        match applied {
            Ok(()) => {
                if !HEAD {
                    let lane = Index::<9>::at::<1>();
                    if row.lane() != Some(lane) {
                        row.move_to_back(lane);
                    }
                }
            }
            Err(code) => {
                let mut vacant = row.into_uninit();
                retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                if HEAD {
                    let _ = carrier.streams().headers().discard(key);
                }
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>()
                        .as_ptr()
                        .drop_in_place();
                    carrier.streams().unhold(key);
                }
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    /// # Safety
    /// This exact selected Duplex owns the connection's established duplex hold.
    pub unsafe fn send<'row, I, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        use sark_core::{
            duplex::{
                input::{Feed, Work},
                machine,
            },
            manifold::schedule::{ControlTurn, DataTurn, WorkClass},
        };
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>();
        let step = {
            let duplex = unsafe { &mut (*pointer.as_ptr()).input };
            let mut bytes = [];
            let mut output = write::raw::Slice::new(&mut bytes);
            let (prepared, feed) = duplex.prepare(output.stage(), &mut Vec::new());
            let step = match prepared {
                Ok(None) => machine::Transaction::Idle,
                Err(error) => machine::Transaction::Violation(error),
                Ok(Some(mut emission)) => {
                    let end = emission.end();
                    let output = emission.output();
                    let parent = ptr::NonNull::from(&mut *output);
                    match output {
                        Some(data) => {
                            let data = ptr::NonNull::from(data);
                            let boundary = match end {
                                machine::End::Open => Boundary::More,
                                machine::End::FinishOutput | machine::End::FinishSession => {
                                    Boundary::End
                                }
                            };
                            let result = {
                                match streams::Writer::new(carrier, key) {
                                    Ok(mut writer) => unsafe {
                                        writer.send_data(
                                            data,
                                            parent,
                                            boundary,
                                            &mut owners::Sink::new(mode, owner),
                                        )
                                    },
                                    Err(error) => Err(error),
                                }
                            };
                            match result {
                                Ok(ControlFlow::Break(block)) => {
                                    emission.pending(ControlFlow::Break(block))
                                }
                                Ok(ControlFlow::Continue(_)) => {
                                    if emission.output().is_none() {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    } else {
                                        emission.pending(ControlFlow::Continue(()))
                                    }
                                }
                                Err(error) => {
                                    let code = reported(owner, key, error, mode, report);
                                    machine::Transaction::Rejected(emission.reject(code))
                                }
                            }
                        }
                        None => match end {
                            machine::End::Open => machine::Transaction::Committed {
                                receipt: ControlFlow::Continue(()),
                                after: emission.commit(),
                            },
                            machine::End::FinishOutput | machine::End::FinishSession => {
                                let result = {
                                    match streams::Writer::new(carrier, key) {
                                        Ok(mut writer) => writer.send_parts(
                                            &[],
                                            &[],
                                            Boundary::End,
                                            streams::Limit::QUANTUM,
                                        ),
                                        Err(error) => Err(error),
                                    }
                                };
                                match result {
                                    Ok(ControlFlow::Continue(_)) => {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    }
                                    Ok(ControlFlow::Break(block)) => {
                                        emission.pending(ControlFlow::Break(block))
                                    }
                                    Err(error) => {
                                        let code = reported(owner, key, error, mode, report);
                                        machine::Transaction::Rejected(emission.reject(code))
                                    }
                                }
                            }
                        },
                    }
                }
            };
            match feed {
                Feed::Idle | Feed::Consumed(()) => {}
            }
            step
        };
        let code = match step {
            machine::Transaction::Idle => {
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data).apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Break(block),
            } => {
                return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data)
                    .apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Continue(()),
            }
            | machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => {
                return ControlTurn::from_step(
                    DataTurn::Progress(WorkClass::Data),
                    WorkClass::Data,
                )
                .apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => {
                let step = match unsafe { &(*pointer.as_ptr()).input }.work() {
                    Work::Idle => DataTurn::Idle,
                    Work::Ready => DataTurn::Progress(WorkClass::Data),
                };
                return ControlTurn::from_step(step, WorkClass::Data).apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Completed);
                return ControlTurn::from_step(DataTurn::Complete, WorkClass::Data);
            }
            machine::Transaction::Rejected(code) => code,
            machine::Transaction::Violation(
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
            ) => numbers::ErrorCode::InternalError,
        };
        unsafe { pointer.as_ptr().drop_in_place() };
        drop(row.into_uninit());
        unsafe { carrier.streams().unhold(key) };

        task::raw::reject::<_, _, _, _, true>(carrier, exchange::Id::new(owner, key), code, mode);
        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
    }

    /// # Safety
    /// The selected DuplexHead owns the still-live hold and pending HPACK transaction.
    pub unsafe fn head<'row, I, F, Owner: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        duo_tag: Tag,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        D: duplex::Session<'d>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        let key = row.key();
        let pointer = row
            .as_mut_ptr()
            .cast::<DuplexState<Tag, input::State<'d, D, event::Buf<'d>>>>();
        let call = exchange::Id::new(owner, key);
        match carrier.streams().headers().try_commit(key) {
            Ok(ControlFlow::Break(_)) => {
                ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row)
            }
            Ok(ControlFlow::Continue(())) => {
                if M::ENABLED || <M::Observer as Transitions>::ENABLED {
                    mode.observe(life::Event::ResponseCommitted {
                        exchange: call,
                        body_bytes: 0,
                        charge: hold::Charge::default(),
                        linked: hold::Charge::default(),
                    });
                }
                unsafe { (*pointer.as_ptr()).tag = duo_tag };
                ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                    .apply(row)
            }
            Err(error) => {
                unsafe { pointer.as_ptr().drop_in_place() };
                drop(row.into_uninit());
                unsafe { carrier.streams().unhold(key) };
                let code = reported(owner, key, error, mode, report);

                task::raw::reject::<_, _, _, _, true>(carrier, call, code, mode);
                ControlTurn::idle()
            }
        }
    }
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
        let (root, ()) = requests.try_vacant(key, ()).map_err(task::raw::rejected)?;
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
                task::raw::reject::<_, _, _, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        let prepared = match writer.prepare(field::Response::new(code, ()), Boundary::End) {
            Ok(prepared) => prepared,
            Err((writer, error)) if error.is_pressure() => {
                drop(writer);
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
        let output = unsafe { task::raw::Output::empty(row, life::Outcome::Rejected) };
        unsafe {
            task::raw::commit::<_, _, _, _, _, _, _, N, true, false, TASK>(
                output,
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

const fn finish(error: FinishError) -> numbers::ErrorCode {
    match error {
        FinishError::Finished | FinishError::Closed => numbers::ErrorCode::ProtocolError,
    }
}

const _: () = {
    assert!(
        size_of::<input::State<'static, duplex::Never, event::Buf<'static>>>()
            <= size_of::<event::Buf<'static>>()
                + size_of::<duplex::machine::Machine<'static, duplex::Never>>()
                + 8
    );
};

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

pub trait Guarded: Sized {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error>;
}

impl Guarded for () {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl Guarded for event::Buf<'_> {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl<'d, C, P> Guarded for flow::raw::Receiver<'d, C, Infallible, Infallible, P>
where
    C: flow::raw::Codec<'d>,
    P: admit::Phase,
{
    fn release<O: credit::Origin, K: Copy, M: life::Mode<K, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: exchange::Id<K, stream::Key>,
    ) -> Result<(), credit::Error> {
        input.release().try_abandon(ledger, &mut mode.body(call))
    }
}

#[doc(hidden)]
pub struct Encoder<'head, 'd, W, M, A, C, const READY: bool = false> {
    native: W,
    target: &'head mut Head<'d>,
    id: Option<request::Id<'d>>,
    storage: A,
    mode: PhantomData<(M, C)>,
}

impl<'head, 'd, W, M, A, C, const READY: bool> Encoder<'head, 'd, W, M, A, C, READY> {
    /// # Safety
    /// The original native head has initialized Empty pending storage.
    /// READY preserves the same connection's prior idle-header admission.
    pub unsafe fn new(
        native: W,
        target: &'head mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
    ) -> Self {
        Self {
            native,
            target,
            id,
            storage,
            mode: PhantomData,
        }
    }
}

impl<'connection, 'head, 'd, F, B, E, M, A, C, const READY: bool>
    Encoder<
        'head,
        'd,
        (
            &'connection mut machine::Connection<'d, crate::ServerRole, F, B, rules::RejectPush, E>,
            stream::Key,
        ),
        M,
        A,
        C,
        READY,
    >
where
    F: rules::Policy,
    B: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
{
    fn writer(
        native: (
            &'connection mut machine::Connection<'d, crate::ServerRole, F, B, rules::RejectPush, E>,
            stream::Key,
        ),
        status: Code,
    ) -> Result<
        streams::Writer<'connection, 'd, crate::ServerRole, F, B, rules::RejectPush, E>,
        conn::Error,
    > {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        if READY {
            streams::Writer::new(native.0, native.1)
        } else {
            native.try_into()
        }
    }

    fn prepare<S, H, V>(
        native: streams::Writer<'connection, 'd, crate::ServerRole, F, B, rules::RejectPush, E>,
        target: &mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
        fields: H,
        value: V,
        end: Boundary,
        source: Option<S>,
    ) -> Result<
        (
            streams::Writer<
                'connection,
                'd,
                crate::ServerRole,
                F,
                B,
                rules::RejectPush,
                E,
                NonNull<Encoded>,
            >,
            A::Owner,
        ),
        (
            streams::Writer<'connection, 'd, crate::ServerRole, F, B, rules::RejectPush, E>,
            conn::Error,
        ),
    >
    where
        H: field::Source,
        V: Body<'d, Infallible>,
        A: StreamSlot<S>,
    {
        let boundary = if value.is_empty() {
            end
        } else {
            Boundary::More
        };
        let native = native.prepare(fields, boundary)?;
        if source.is_some() {
            target.state = State::Streaming;
        }
        let value = match <V as Body<'d, Infallible>>::try_prepare(value) {
            Ok(value) => value,
            Err(error) => return Err((native.discard(), conn::Error::Response(error))),
        };
        if let Err(error) = <V as Body<'d, Infallible>>::store::<false, S, Self>(value, target, id)
        {
            return Err((native.discard(), error));
        }
        Ok((native, storage.insert(source)))
    }
}

impl<'connection, 'head, 'response, 'd: 'response, F, B, E, M, A, C, S, Kind, const READY: bool>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind>
    for Encoder<
        'head,
        'd,
        (
            &'connection mut machine::Connection<'d, crate::ServerRole, F, B, rules::RejectPush, E>,
            stream::Key,
        ),
        M,
        A,
        C,
        READY,
    >
where
    F: rules::Policy,
    B: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
    C: Copy,
    M: life::Mode<C, stream::Key>,
    A: StreamSlot<S>,
{
    type Done = Result<
        Result<
            (
                streams::Writer<
                    'connection,
                    'd,
                    crate::ServerRole,
                    F,
                    B,
                    rules::RejectPush,
                    E,
                    NonNull<Encoded>,
                >,
                A::Owner,
            ),
            (
                streams::Writer<'connection, 'd, crate::ServerRole, F, B, rules::RejectPush, E>,
                conn::Error,
            ),
        >,
        conn::Error,
    >;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        V: Body<'d, Infallible>,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: V,
    ) -> Self::Done {
        let status = Status::code(status);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                Response::new(status, fields),
                fixed::Body::new(&[]),
                Boundary::End,
                None::<S>,
            )),
            Ok(Content::Allowed | Content::Tunnel) => Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                Response::new(status, fields),
                body,
                Boundary::End,
                None::<S>,
            )),
            Err(error) => Ok(Err((native, error))),
        }
    }

    fn sized_static<
        'body: 'd,
        Status: status::Source,
        H: field::Source<headers::Application>,
        const N: usize,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done {
        let status = Status::code(status);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let length = field::Entry::content_length::<N>();
        let (length, bytes): (_, &[u8]) = match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Allowed) => (Some(length), body),
            Ok(Content::Suppressed) => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Ok(Content::Forbidden | Content::Empty) => (None, &[]),
            Ok(Content::Tunnel) => (None, body),
            Err(error) => return Ok(Err((native, error))),
        };
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            (Response::new(status, fields), length),
            fixed::Body::new(bytes),
            Boundary::End,
            None::<S>,
        ))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let status = Status::code(status);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(Self::prepare(
                    native,
                    target,
                    id,
                    storage,
                    Response::new(status, fields),
                    fixed::Body::new(&[]),
                    Boundary::End,
                    None::<S>,
                ));
            }
            Ok(Content::Allowed | Content::Tunnel) => {}
            Err(error) => return Ok(Err((native, error))),
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Ok(Err((native, conn::Error::Size(error.into()))));
            }
        };
        'inline: {
            let bytes = unsafe { target.pending.spare() };
            let dest = match write::raw::Slice::uninit(bytes).try_limit(limit, 0) {
                Ok(dest) => dest,
                Err(_) => break 'inline,
            };
            let extent = match encoded::write::<EXACT, _, _>(body, dest) {
                Ok(extent) => extent,
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            };
            let boundary = if extent == 0 {
                Boundary::End
            } else {
                Boundary::More
            };
            let native = match native.prepare(Response::new(status, fields), boundary) {
                Ok(native) => native,
                Err(error) => return Ok(Err(error)),
            };
            unsafe { target.pending.commit(extent) };
            return Ok(Ok((native, storage.insert(None))));
        }
        let body = if EXACT {
            match encoded::build::<_, storage::Exact>(body, limit) {
                Ok(body) => body.into_shared(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        } else {
            match encoded::build::<_, storage::Owned>(body, limit) {
                Ok(body) => body.freeze(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        };
        match storage::NonEmpty::try_new(body) {
            Ok(body) => {
                let native = match native.prepare(Response::new(status, fields), Boundary::More) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                target.pending = Pending::single(body.into());
                Ok(Ok((native, storage.insert(None))))
            }
            Err(body) => {
                let native = match native.prepare(Response::new(status, fields), Boundary::End) {
                    Ok(native) => native,
                    Err(error) => return Ok(Err(error)),
                };
                drop(body);
                Ok(Ok((native, storage.insert(None))))
            }
        }
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: dispatch::Source<Kind>,
    {
        let status = Status::code(status);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let content = match native
            .method()
            .map(|method| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => {
                return Ok(Self::prepare(
                    native,
                    target,
                    id,
                    storage,
                    Response::new(status, fields),
                    fixed::Body::new(&[]),
                    Boundary::End,
                    None::<S>,
                ));
            }
            Ok(content @ (Content::Allowed | Content::Tunnel)) => content,
            Err(error) => return Ok(Err((native, error))),
        };
        let Some(source) = source else {
            return Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                Response::new(status, fields),
                fixed::Body::new(&[]),
                Boundary::End,
                None::<S>,
            ));
        };
        if <S as dispatch::Source<Kind>>::KNOWN && matches!(content, Content::Allowed) {
            let mut digits = [MaybeUninit::uninit(); 20];
            let length = field::Entry::content_length_in(
                <S as dispatch::Source<Kind>>::length(&source),
                &mut digits,
            );
            return Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                (Response::new(status, fields), [length]),
                fixed::Body::new(&[]),
                Boundary::More,
                Some(source),
            ));
        }
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            Response::new(status, fields),
            fixed::Body::new(&[]),
            Boundary::More,
            Some(source),
        ))
    }
}

impl<'place, 'head, 'd: 'place, W, M, A, C: Copy, S, const READY: bool>
    Destination<'place, 'd, S, Infallible> for Encoder<'head, 'd, W, M, A, C, READY>
where
    M: life::Mode<C, stream::Key>,
{
    type Place = &'place mut Head<'d>;
    type Stored = Result<(), conn::Error>;

    fn empty(_: Self::Place) -> Self::Stored {
        Ok(())
    }

    fn owned(head: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        let body = storage::NonEmpty::<storage::Shared>::try_from(body)
            .map_err(storage::AllocError::Exhausted)
            .map_err(owned::Error::Storage)
            .map_err(conn::Error::Response)?;
        head.pending = Pending::single(body.into());
        Ok(())
    }

    fn allocated(head: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending = Pending::single(storage::NonEmpty::<storage::Shared>::from(body).into());
        Ok(())
    }

    fn shared<const COPIED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            head.copied = true;
        } else if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending = Pending::single(body.into());
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            head.linked = if INPUT {
                body.charge()
            } else {
                hold::Charge::default()
            };
        }
        head.pending = Pending::Retained(body);
        Ok(())
    }

    fn fixed<const DEFERRED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        head.pending = Pending::single(body.into());
        Ok(())
    }
}
