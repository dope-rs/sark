use o3::buffer::storage::Shared;
use std::{mem::MaybeUninit, ptr::NonNull, slice};

use o3::{
    buffer::{hold, resident},
    mem::slot,
};
use sark_core::{
    body::{self, credit},
    life::{self, owners},
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{conn::machine, frame::numbers, server, stream};

#[repr(C)]
pub struct Inline {
    _align: [usize; 0],
    bytes: [MaybeUninit<u8>; Inline::CAPACITY],
    extent: u8,
    sent: u8,
}

impl Inline {
    pub(in crate::server::response) const CAPACITY: usize =
        size_of::<Shared<resident::State<'static>>>() - size_of::<usize>() - 2 * size_of::<u8>();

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
        // The H2 outcome admits written within the exact offered suffix.
        self.sent = self.sent.wrapping_add(written as u8);
    }
}

const _: () = {
    assert!(Inline::CAPACITY > 0);
    assert!(Inline::CAPACITY <= u8::MAX as usize);
    assert!(
        size_of::<Inline>() + size_of::<usize>() == size_of::<Shared<resident::State<'static>>>()
    );
    assert!(align_of::<Inline>() == align_of::<usize>());
};

pub(super) const INLINE_TAG: u8 = 1;

#[repr(C)]
struct InlineLayout {
    tag: u8,
    value: Inline,
}

const _: () = {
    assert!(size_of::<super::Pending<'_>>() >= size_of::<InlineLayout>());
    assert!(align_of::<super::Pending<'_>>() >= align_of::<InlineLayout>());
};

/// # Safety
/// The caller exclusively owns this original Empty pending value.
pub unsafe fn inline_bytes<'a>(
    pending: &'a mut super::Pending<'_>,
) -> &'a mut [MaybeUninit<u8>; Inline::CAPACITY] {
    let value = std::ptr::from_mut(pending).cast::<InlineLayout>();
    unsafe { &mut *std::ptr::addr_of_mut!((*value).value.bytes) }
}

/// # Safety
/// The same Empty value contains the initialized prefix admitted by its Slice.
pub unsafe fn commit_inline(pending: &mut super::Pending<'_>, extent: usize) {
    if extent != 0 {
        let value = std::ptr::from_mut(pending).cast::<InlineLayout>();
        unsafe {
            std::ptr::addr_of_mut!((*value).value.extent).write(extent as u8);
            std::ptr::addr_of_mut!((*value).value.sent).write(0);
            std::ptr::addr_of_mut!((*value).tag).write(INLINE_TAG);
        }
    }
}

pub fn head<'a, 'd>(
    mut target: o3::mem::slot::raw::Vacant<'a, super::Head<'d>>,
    state: sark_core::manifold::task::response::State,
    count: super::Count,
) -> o3::mem::slot::Occupied<'a, super::Head<'d>> {
    let target_ptr = target.get_mut().as_mut_ptr();
    // SAFETY: the caller's vacancy retains this exact final head field exclusively.
    unsafe {
        std::ptr::addr_of_mut!((*target_ptr).pending).write(super::Pending::empty());
        std::ptr::addr_of_mut!((*target_ptr).state).write(state);
        std::ptr::addr_of_mut!((*target_ptr).linked).write(o3::buffer::hold::Charge::default());
        std::ptr::addr_of_mut!((*target_ptr).copied).write(false);
        std::ptr::addr_of_mut!((*target_ptr).count).write(count);
        target.assume_init()
    }
}

#[repr(C)]
#[doc(hidden)]
pub struct HeadLayout<'d, T> {
    pub(in crate::server) tag: T,
    pub head: super::Head<'d>,
}

#[repr(C)]
#[doc(hidden)]
pub struct BodyLayout<'d, T, S = sark_core::manifold::task::response::State> {
    pub(in crate::server) tag: T,
    pub pending: super::Pending<'d>,
    pub(in crate::server) state: S,
}

/// # Safety
/// The generated value has the primitive representation T and its only field is Head.
pub unsafe fn head_ptr<'d, T: Copy, I>(
    value: std::ptr::NonNull<I>,
) -> std::ptr::NonNull<super::Head<'d>> {
    unsafe {
        value
            .byte_add(std::mem::offset_of!(HeadLayout<'d, T>, head))
            .cast()
    }
}

/// # Safety
/// The exact Head prefix is initialized, its loan ended, and all other old payload fields were consumed.
pub unsafe fn body_tag<T: Copy>(tag: *mut T, body: T) {
    const {
        assert!(
            std::mem::offset_of!(HeadLayout<'_, T>, head)
                + std::mem::offset_of!(super::Head<'_>, pending)
                == std::mem::offset_of!(BodyLayout<'_, T>, pending)
        );
        assert!(
            std::mem::offset_of!(HeadLayout<'_, T>, head)
                + std::mem::offset_of!(super::Head<'_>, state)
                == std::mem::offset_of!(BodyLayout<'_, T>, state)
        );
    }
    unsafe { tag.write(body) };
}

pub(in crate::server) fn into_pending<'d>(
    head: o3::mem::slot::Occupied<'_, super::Head<'d>>,
) -> super::Pending<'d> {
    let mut vacant = head.into_uninit();
    // Only Pending owns destruction; the remaining Head fields are plain facts.
    unsafe { std::ptr::addr_of!((*vacant.get_mut().as_mut_ptr()).pending).read() }
}

/// # Safety
/// target is this same generated Incoming's newly admitted, uninitialized place;
/// body_tag selects its original Body layout with this exact primitive tag type.
pub(in crate::server) unsafe fn chunk<'d, I, T: Copy, K: Copy, M>(
    target: std::ptr::NonNull<I>,
    body_tag: T,
    source: sark_http::payload::response::dispatch::chunk::Chunk<'d>,
) -> o3::buffer::hold::Charge
where
    M: sark_core::life::Mode<K, crate::stream::Key>,
{
    let body = target.cast::<BodyLayout<'d, T>>().as_ptr();
    unsafe {
        std::ptr::addr_of_mut!((*body).pending).write(super::Pending::single(source.into_owner()));
        std::ptr::addr_of_mut!((*body).state)
            .write(sark_core::manifold::task::response::State::Streaming);
        std::ptr::addr_of_mut!((*body).tag).write(body_tag);
    }
    if M::ENABLED {
        unsafe { (*body).pending.retention() }
    } else {
        o3::buffer::hold::Charge::default()
    }
}

#[repr(C)]
pub struct Status<Tag> {
    pub tag: Tag,
    pub code: sark_http::payload::response::status::Code,
}

#[repr(C)]
pub struct Duplex<'d, Tag, H, B> {
    pub tag: Tag,
    pub response: MaybeUninit<super::Head<'d>>,
    pub head: H,
    pub content_length: Option<usize>,
    pub body: B,
}

#[repr(C)]
pub struct DuplexState<Tag, I> {
    pub tag: Tag,
    pub input: I,
}

pub(in crate::server) fn retire<'d, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    if LOCAL && !CLOSED {
        if let Some(write) = connection.streams().retire(key, code) {
            crate::server::task::release_retired(mode, connection_id, write, cause::Staging::Reset);
        }
    }
}

pub fn credited<'d, I: body::Release, O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) -> Result<(), server::payload::Error>
where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    let release = I::release(input);
    released::<_, _, _, _, _, LOCAL, CLOSED>(
        release,
        ledger,
        connection,
        connection_id,
        key,
        mode,
        code,
    )
}

pub fn ready<'d, I, O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    drop(input);
    retire::<_, _, _, _, LOCAL, CLOSED>(connection, connection_id, key, mode, code);
}

pub fn pending<'d, O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    input: credit::raw::Loan<slot::Occupied<'_, server::response::Pending<'d>>, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    retire::<_, _, _, _, LOCAL, CLOSED>(connection, connection_id, key, mode, code);
    let charge = if M::ENABLED {
        input.get().retention()
    } else {
        hold::Charge::default()
    };
    drop(input);
    if M::ENABLED {
        owners::Projection::new(mode).apply(owner::Effect::new(
            life::exchange::Id::new(connection_id, key),
            charge,
            owner::Change::StagingReleased(if CLOSED {
                cause::Staging::Closed
            } else {
                cause::Staging::Reset
            }),
        ));
    }
}

/// # Safety
/// This Status, End, or Task variant has no field requiring destruction.
pub unsafe fn empty<'d, I, O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    retire::<_, _, _, _, LOCAL, CLOSED>(connection, connection_id, key, mode, code);
    drop(input.into_uninit());
}

/// # Safety
/// HEAD and DUPLEX describe this selected output on the same connection/key.
/// A duplex output owns that key's outstanding duplex reservation.
pub unsafe fn output<
    'd,
    I,
    O,
    C: Copy,
    F,
    E,
    M,
    const HEAD: bool,
    const DUPLEX: bool,
    const LOCAL: bool,
    const CLOSED: bool,
>(
    input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    retire::<_, _, _, _, LOCAL, CLOSED>(connection, connection_id, key, mode, code);
    if HEAD {
        connection.streams().headers().discard(key);
    }
    drop(input);
    if DUPLEX {
        unsafe { connection.release_duplex(key) };
    }
}

fn released<'d, O, C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
    release: credit::Release<O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    connection: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        E,
    >,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) -> Result<(), server::payload::Error>
where
    O: credit::Origin,
    F: rules::Policy,
    E: crate::conn::event::Evidence,
    M: life::Mode<C, stream::Key>,
{
    let result = {
        let mut evidence = mode.body(life::exchange::Id::new(connection_id, key));
        release.try_abandon(ledger, &mut evidence)
    };
    match result {
        Ok(()) => {
            retire::<_, _, _, _, LOCAL, CLOSED>(connection, connection_id, key, mode, code);
            Ok(())
        }
        Err(error) => Err(server::payload::Error::Body(body::Error::Credit(error))),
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
    entry: sark_core::manifold::schedule::Entry<'_, stream::Key, I, N>,
    credit: &mut credit::raw::Account,
    connection: &mut machine::Connection<'d, crate::ServerRole, F, Shared<resident::State<'d>>>,
    connection_id: C,
    key: stream::Key,
    mode: &mut M,
    code: numbers::ErrorCode,
) where
    I: crate::server::task::Inputs<'d>,
    F: rules::Policy,
    M: life::Mode<C, stream::Key>,
{
    credit.scope(|mut ledger| {
        let mut entry = core::mem::ManuallyDrop::new(entry);
        let mut input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
        let payload = NonNull::from(unsafe { input.as_mut_ptr().as_mut() }.get_mut());
        let metadata = input.as_mut_ptr();
        let input = unsafe { input.project(payload) };
        let vacant = unsafe { metadata.as_ptr().read() }.into_uninit();
        if let Err(error) = I::reset::<_, _, _, _, _, LOCAL, CLOSED>(
            input,
            &mut ledger,
            connection,
            connection_id,
            key,
            mode,
            code,
        ) {
            if CLOSED {
                M::diagnostic(mode, &error);
            } else if LOCAL {
                retire::<_, _, _, _, true, false>(
                    connection,
                    connection_id,
                    key,
                    mode,
                    error.code(),
                );
            } else {
                connection.streams().cancel(key, error.code());
            }
        }
        drop(vacant);
    });
}

impl<'d> sark_core::duplex::input::Buf<'d> for crate::conn::event::Buf<'d> {
    type Input = crate::conn::event::DataPayload<'d>;
    type Error = crate::server::payload::Error;
    type Receipt = ();

    fn state(&self) -> sark_core::duplex::input::Buffer {
        if self.is_empty() {
            sark_core::duplex::input::Buffer::Empty
        } else {
            sark_core::duplex::input::Buffer::Queued
        }
    }

    fn push(
        &mut self,
        input: Self::Input,
    ) -> Result<(), o3::mem::Rejected<Self::Input, Self::Error>> {
        // The private H2 Input issuer and its selected event retain this exact native Header.
        unsafe { input.try_append(self) }.map_err(|rejected| {
            let (input, error) = rejected.into_parts();
            o3::mem::Rejected::new(input, crate::server::payload::Error::Segments(error))
        })
    }

    fn take(&mut self) -> sark_core::duplex::input::Take<'d, Self::Receipt> {
        match crate::conn::event::Buf::take(self) {
            None => sark_core::duplex::input::Take::Empty,
            Some(input) => sark_core::duplex::input::Take::Item {
                input: input.into_inline(),
                receipt: (),
            },
        }
    }
}

pub trait Guarded: Sized {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: life::exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error>;
}

impl Guarded for () {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: life::exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl Guarded for crate::conn::event::Buf<'_> {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: life::exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl<'d, C, P> Guarded
    for body::Body<'d, C, core::convert::Infallible, core::convert::Infallible, P>
where
    C: body::Codec<'d>,
    P: body::admit::Phase,
{
    fn release<O: credit::Origin, K: Copy, M: life::Mode<K, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: life::exchange::Id<K, stream::Key>,
    ) -> Result<(), credit::Error> {
        body::Release::release(input).try_abandon(ledger, &mut mode.body(call))
    }
}
