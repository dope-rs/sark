use super::State;
use crate::{
    Code,
    server::{
        config::{Call, Limits},
        input::Input,
        output::Phase,
        runtime::state::Io,
    },
};
use o3::mem::slot;
use o3::{buffer::raw::Initializer, depot::index::set};
use sark_core::manifold::{schedule, stream::Boundary};
use sark_h2::server::{app, response::Pending};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ptr::{self, NonNull},
};

#[repr(C)]
struct InputVariant<'d, R, T> {
    tag: u8,
    route: R,
    input: Input<'d, T>,
}

#[repr(C)]
struct UnaryVariant<'d> {
    tag: u8,
    pending: Pending<'d>,
    phase: Phase,
}

#[repr(C)]
pub(in crate::server) struct StreamVariant<'d, P: Iterator, F = Phase> {
    tag: u8,
    pub(in crate::server) producer: P,
    pub(in crate::server) item: Option<P::Item>,
    pub(in crate::server) pending: Pending<'d>,
    pub(in crate::server) phase: F,
}

#[repr(C)]
struct StatusVariant {
    tag: u8,
    code: Code,
    phase: Phase<Infallible>,
}

fn pointer<C>(call: &mut app::Slot<'_, '_, C>) -> NonNull<C> {
    NonNull::from(call.get_mut().get_mut()).cast()
}

/// # Safety
/// The vacancy and ready entry are the same original startup projection.
pub unsafe fn input<'id, 'd, R, P: Iterator, T: Default>(
    call: app::Begin<'id, '_, '_, State<'d, R, P, Code, T>>,
    route: R,
    limit: usize,
    boundary: Boundary,
    ready: app::Ready<'id, '_, Call>,
) {
    let mut vacant = call.into_inner().into_inner();
    let ready = ready.into_inner();
    let target = vacant.as_mut_ptr().cast::<InputVariant<'d, R, T>>();
    // SAFETY: the original repr(u8) input variant has this repr(C) field layout.
    let place = unsafe {
        slot::raw::Vacant::new(
            &mut *ptr::addr_of_mut!((*target.as_ptr()).input).cast::<MaybeUninit<Input<'d, T>>>(),
        )
    };
    let input = Input::init(place, limit, boundary);
    mem::forget(input.into_uninit());
    unsafe {
        ptr::addr_of_mut!((*target.as_ptr()).route).write(route);
        ptr::addr_of_mut!((*target.as_ptr()).tag).write(0);
        let entry = vacant.assume_init(None);
        if matches!(boundary, Boundary::End) {
            ready.set(set::Id::at::<0>());
        }
        drop(entry);
    }
}

/// # Safety
/// The original selected vacancy has no initialized call payload.
pub unsafe fn reject<'d, R, P: Iterator, T>(
    call: app::Begin<'_, '_, '_, State<'d, R, P, Code, T>>,
    code: Code,
) {
    let mut vacant = call.into_inner().into_inner();
    unsafe {
        write_status(vacant.as_mut_ptr(), code, Phase::Head);
        drop(vacant.assume_init(Some(schedule::WorkClass::Control)));
    }
}

/// # Safety
/// The selected original slot still contains Input and its route has not been taken.
/// Consume the route exactly once before complete or take.
pub unsafe fn route<'d, R, P: Iterator, T>(
    call: &mut app::Slot<'_, '_, State<'d, R, P, Code, T>>,
) -> R {
    let at = pointer(call).cast::<InputVariant<'d, R, T>>().as_ptr();
    unsafe { ptr::addr_of!((*at).route).read() }
}

/// # Safety
/// This original Input remains initialized. End the loan before complete or take.
pub unsafe fn trailers<'a, 'd, R, P: Iterator, T>(
    call: &'a mut app::Slot<'_, '_, State<'d, R, P, Code, T>>,
) -> &'a mut T {
    let at = pointer(call).cast::<InputVariant<'d, R, T>>().as_ptr();
    unsafe { &mut *ptr::addr_of_mut!((*at).input.trailers) }
}

unsafe fn completed_input<'a, 'd, R, P: Iterator, T>(
    call: &'a mut app::Slot<'_, '_, State<'d, R, P, Code, T>>,
) -> slot::Occupied<'a, Input<'d, T>> {
    let at = pointer(call).cast::<InputVariant<'d, R, T>>().as_ptr();
    // SAFETY: this same completed Input transfers its sole destructor to the field loan.
    unsafe {
        slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*at).input).cast::<MaybeUninit<_>>())
            .assume_init()
    }
}

/// # Safety
/// Call, ready and IO are the original completed Input selection; its route was taken.
/// Consume Input once. Drop detached route/trailer owners, then initialize output
/// before Application returns; the parent destructor must not run before that.
pub unsafe fn complete<'id, 'd, M, R, P: Iterator, T>(
    call: &mut app::Slot<'id, '_, State<'d, R, P, Code, T>>,
    ready: &mut app::Ready<'id, '_, Call>,
    io: &mut app::Io<'id, '_, Io<'d>>,
) -> Result<M, Code>
where
    M: prost::Message + Default,
{
    let index = ready.get_mut().index().raw();
    let io = io.get_mut();
    let mut input = unsafe { completed_input(call) };
    unsafe { io.release(index, input.get_mut()) };
    let decoded = match unsafe { io.one(index) } {
        Ok(front) => M::decode(front.get().cursor()).map_err(|_| Code::Internal),
        Err(code) => Err(code),
    };
    drop(input);
    unsafe { io.clear_messages(index) };
    decoded
}

/// # Safety
/// Call, ready and IO are the original completed Input selection; its route was taken.
/// Consume Input once. Drop detached route/trailer owners, then initialize output
/// before Application returns; the parent destructor must not run before that.
pub unsafe fn take<'id, 'd, R, P: Iterator, T>(
    call: &mut app::Slot<'id, '_, State<'d, R, P, Code, T>>,
    ready: &mut app::Ready<'id, '_, Call>,
    io: &mut app::Io<'id, '_, Io<'d>>,
) -> Result<crate::message::Frame<'d>, Code> {
    let index = ready.get_mut().index().raw();
    let io = io.get_mut();
    let mut input = unsafe { completed_input(call) };
    unsafe { io.release(index, input.get_mut()) };
    let selected = unsafe { io.one(index) };
    drop(input);
    match selected {
        Ok(front) => Ok(front.pop()),
        Err(code) => {
            unsafe { io.clear_messages(index) };
            Err(code)
        }
    }
}

/// # Safety
/// Input was consumed from this original slot and IO. Failed encoding leaves
/// Empty Pending, so the same slot can receive Status without another destructor.
pub unsafe fn unary<'id, 'd, R, P: Iterator, T, I: Initializer>(
    call: &mut app::Slot<'id, '_, State<'d, R, P, Code, T>>,
    io: &mut app::Io<'id, '_, Io<'d>>,
    value: I,
    limits: &Limits,
) -> Result<(), Code> {
    let at = pointer(call).cast::<UnaryVariant<'d>>().as_ptr();
    unsafe {
        ptr::addr_of_mut!((*at).pending).write(Pending::Empty);
        ptr::addr_of_mut!((*at).phase).write(Phase::Head);
        ptr::addr_of_mut!((*at).tag).write(1);
        io.get_mut().encode::<false, true, _>(
            &mut *ptr::addr_of_mut!((*at).pending),
            value,
            limits,
        )?;
    }
    Ok(())
}

/// # Safety
/// Input was consumed; the original slot and ready entry receive one producer.
pub unsafe fn stream<'id, 'd, R, P: Iterator, T>(
    call: &mut app::Slot<'id, '_, State<'d, R, P, Code, T>>,
    producer: P,
    ready: app::Ready<'id, '_, Call>,
) {
    let at = pointer(call).cast::<StreamVariant<'d, P>>().as_ptr();
    unsafe {
        ptr::addr_of_mut!((*at).producer).write(producer);
        ptr::addr_of_mut!((*at).item).write(None);
        ptr::addr_of_mut!((*at).pending).write(Pending::Empty);
        ptr::addr_of_mut!((*at).phase).write(Phase::Head);
        ptr::addr_of_mut!((*at).tag).write(2);
    }
    ready.into_inner().set(set::Id::at::<1>());
}

/// # Safety
/// Input was consumed and this original slot contains no owned output payload.
pub unsafe fn status<'d, R, P: Iterator, T>(
    call: &mut app::Slot<'_, '_, State<'d, R, P, Code, T>>,
    code: Code,
) {
    unsafe { write_status(pointer(call), code, Phase::Head) };
}

/// # Safety
/// Every owned payload in the original selected row has already been consumed.
pub(in crate::server) unsafe fn write_status<'d, R, P: Iterator, T>(
    row: NonNull<State<'d, R, P, Code, T>>,
    code: Code,
    phase: Phase<Infallible>,
) {
    let at = row.cast::<StatusVariant>().as_ptr();
    unsafe {
        ptr::addr_of_mut!((*at).code).write(code);
        ptr::addr_of_mut!((*at).phase).write(phase);
        ptr::addr_of_mut!((*at).tag).write(3);
    }
}

impl<'d, R, P: Iterator, T> State<'d, R, P, Code, T> {
    /// # Safety
    /// This unchanged original row was selected from its owner's semantic bitmap.
    #[inline]
    pub(in crate::server) unsafe fn input(&mut self) -> &mut Input<'d, T> {
        // This is the existing active Input field, borrowed for the receiver lifetime.
        unsafe { &mut (*ptr::from_mut(self).cast::<InputVariant<'d, R, T>>()).input }
    }

    /// # Safety
    /// This original row was selected from its producer bitmap or blocked sweep.
    #[inline]
    pub(in crate::server) unsafe fn producer(
        &mut self,
    ) -> &mut StreamVariant<'d, P, Phase<Infallible>> {
        // The original Stream fields are unchanged and its phase is Head or Body.
        unsafe { &mut *ptr::from_mut(self).cast() }
    }

    /// # Safety
    /// This original row is selected by its native Runtime and owns initialized output.
    #[inline]
    pub(in crate::server) unsafe fn output(&mut self) -> &mut State<'d, Infallible, P, Code, T> {
        // Only the inactive Input arm changes; all live output fields are identical.
        unsafe { &mut *ptr::from_mut(self).cast() }
    }

    /// # Safety
    /// This original DATA selection still owns its Unary or Stream payload.
    #[inline]
    pub(in crate::server) unsafe fn data(
        &mut self,
    ) -> &mut State<'d, Infallible, P, Infallible, T> {
        // Input and Status are uninhabited; the two live message arms are unchanged.
        unsafe { &mut *ptr::from_mut(self).cast() }
    }
}
