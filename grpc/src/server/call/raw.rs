use crate::{
    Code,
    protocol::request,
    server::{
        config::{Call, Limits},
        input::Input,
        output::Phase,
        runtime::state,
    },
};
use o3::{base::cell::region, mem::slot};
use o3::{buffer, depot::index::set};
use sark_core::manifold::{schedule, stream::Boundary};
use sark_h2::{conn::DataBlock, server::response, stream::Key};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ptr::{self, NonNull},
};

type Slot<'id, 'a, C> = region::Value<region::Identity<'id>, slot::raw::Vacant<'a, C>>;
type Ready<'id, 'a> = region::Value<
    region::Identity<'id>,
    set::Entry<&'a set::State<Call, usize, 3>, Call, usize, 3>,
>;
type Io<'id, 'a, 'd> = region::Value<region::Identity<'id>, &'a mut state::raw::Io<'d>>;
type Begin<'id, 'a, 'row, C> = region::Value<
    region::Identity<'id>,
    slot::Occupied<'a, schedule::Vacant<'row, Key, C, DataBlock, 7>>,
>;

/// # Safety
/// Publish only the selected call and return completed call payloads initialized.
pub unsafe trait Application<'d> {
    /// # Safety
    /// The vacancy and ready entry belong to this same selected call.
    unsafe fn begin_call<'id>(
        head: request::Head,
        limits: &Limits,
        call: Begin<'id, '_, '_, Self::Call>,
        ready: Ready<'id, '_>,
        boundary: Boundary,
    );

    type Call;

    /// # Safety
    /// The slot contains completed Input from the same IO and ready row.
    /// Consume Input once and initialize the slot before returning.
    unsafe fn respond_call<'id>(
        call: Slot<'id, '_, Self::Call>,
        ready: Ready<'id, '_>,
        io: Io<'id, '_, 'd>,
        limits: &Limits,
    );
}

#[repr(u8)]
pub enum State<'d, R, P: Iterator, C = Code, T = ()> {
    Input {
        route: R,
        input: Input<'d, T>,
    } = 0,
    Unary {
        pending: response::raw::Pending<'d>,
        phase: Phase,
    } = 1,
    Stream {
        producer: P,
        item: Option<P::Item>,
        pending: response::raw::Pending<'d>,
        phase: Phase,
    } = 2,
    Status {
        code: C,
        phase: Phase<Infallible>,
    } = 3,
}

#[repr(C)]
struct InputVariant<'d, R, T> {
    tag: u8,
    route: R,
    input: Input<'d, T>,
}

#[repr(C)]
struct UnaryVariant<'d> {
    tag: u8,
    pending: response::raw::Pending<'d>,
    phase: Phase,
}

#[repr(C)]
pub(in crate::server) struct Stream<'d, P: Iterator, F = Phase> {
    tag: u8,
    pub(in crate::server) producer: P,
    pub(in crate::server) item: Option<P::Item>,
    pub(in crate::server) pending: response::raw::Pending<'d>,
    pub(in crate::server) phase: F,
}

#[repr(C)]
struct Status {
    tag: u8,
    code: Code,
    phase: Phase<Infallible>,
}

impl<'d, R, P: Iterator, T> State<'d, R, P, Code, T> {
    /// # Safety
    /// The vacancy and ready entry are the same original startup projection.
    pub unsafe fn begin<'id>(
        call: Begin<'id, '_, '_, Self>,
        route: R,
        limit: usize,
        boundary: Boundary,
        ready: Ready<'id, '_>,
    ) where
        T: Default,
    {
        let mut vacant = call.into_inner().into_inner();
        let ready = ready.into_inner();
        let target = vacant.as_mut_ptr().cast::<InputVariant<'d, R, T>>();
        // SAFETY: the original repr(u8) input variant has this repr(C) field layout.
        let place = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::addr_of_mut!((*target.as_ptr()).input)
                    .cast::<MaybeUninit<Input<'d, T>>>(),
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
    pub unsafe fn reject(call: Begin<'_, '_, '_, Self>, code: Code) {
        let mut vacant = call.into_inner().into_inner();
        unsafe {
            Self::write_status(vacant.as_mut_ptr(), code, Phase::Head);
            drop(vacant.assume_init(Some(schedule::WorkClass::Control)));
        }
    }

    /// # Safety
    /// The selected original slot still contains Input and its route has not been taken.
    /// Consume the route exactly once before complete or take.
    pub unsafe fn route(call: &mut Slot<'_, '_, Self>) -> R {
        let at = call
            .get_mut()
            .get_mut()
            .as_mut_ptr()
            .cast::<InputVariant<'d, R, T>>();
        unsafe { ptr::addr_of!((*at).route).read() }
    }

    /// # Safety
    /// This original Input remains initialized. End the loan before complete or take.
    pub unsafe fn trailers<'a>(call: &'a mut Slot<'_, '_, Self>) -> &'a mut T {
        let at = call
            .get_mut()
            .get_mut()
            .as_mut_ptr()
            .cast::<InputVariant<'d, R, T>>();
        unsafe { &mut *ptr::addr_of_mut!((*at).input.trailers) }
    }

    unsafe fn input_field<'a>(
        call: &'a mut Slot<'_, '_, Self>,
    ) -> slot::Occupied<'a, Input<'d, T>> {
        let at = call
            .get_mut()
            .get_mut()
            .as_mut_ptr()
            .cast::<InputVariant<'d, R, T>>();
        // SAFETY: this same completed Input transfers its sole destructor to the field loan.
        unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*at).input).cast::<MaybeUninit<_>>())
                .assume_init()
        }
    }

    /// # Safety
    /// Original call, ready and IO select completed Input whose route was taken.
    /// Consume Input and detached owners once; initialize output before Application returns or parent Drop.
    pub unsafe fn complete<'id, M>(
        call: &mut Slot<'id, '_, Self>,
        ready: &mut Ready<'id, '_>,
        io: &mut Io<'id, '_, 'd>,
    ) -> Result<M, Code>
    where
        M: prost::Message + Default,
    {
        let index = ready.get_mut().index().raw();
        let io = io.get_mut();
        let mut input = unsafe { Self::input_field(call) };
        unsafe { io.release(index, input.get_mut()) };
        let decoded = match unsafe { io.one(index) } {
            Ok(front) => M::decode(front.get().cursor()).map_err(|_| Code::Internal),
            Err(code) => Err(code),
        };
        drop(input);
        unsafe { io.clear_frames(index) };
        decoded
    }

    /// # Safety
    /// Original call, ready and IO select completed Input whose route was taken.
    /// Consume Input and detached owners once; initialize output before Application returns or parent Drop.
    pub unsafe fn take<'id>(
        call: &mut Slot<'id, '_, Self>,
        ready: &mut Ready<'id, '_>,
        io: &mut Io<'id, '_, 'd>,
    ) -> Result<crate::message::Frame<'d>, Code> {
        let index = ready.get_mut().index().raw();
        let io = io.get_mut();
        let mut input = unsafe { Self::input_field(call) };
        unsafe { io.release(index, input.get_mut()) };
        let selected = unsafe { io.one(index) };
        drop(input);
        match selected {
            Ok(front) => Ok(front.pop()),
            Err(code) => {
                unsafe { io.clear_frames(index) };
                Err(code)
            }
        }
    }

    /// # Safety
    /// Input was consumed from this original slot and IO. Failed encoding leaves
    /// Empty Pending, so the same slot can receive Status without another destructor.
    pub unsafe fn unary<'id, I: buffer::raw::Initializer>(
        call: &mut Slot<'id, '_, Self>,
        io: &mut Io<'id, '_, 'd>,
        value: I,
        limits: &Limits,
    ) -> Result<(), Code> {
        let at = call
            .get_mut()
            .get_mut()
            .as_mut_ptr()
            .cast::<UnaryVariant<'d>>();
        unsafe {
            ptr::addr_of_mut!((*at).pending).write(response::raw::Pending::Empty);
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
    pub unsafe fn stream<'id>(call: &mut Slot<'id, '_, Self>, producer: P, ready: Ready<'id, '_>) {
        let at = call
            .get_mut()
            .get_mut()
            .as_mut_ptr()
            .cast::<Stream<'d, P>>();
        unsafe {
            ptr::addr_of_mut!((*at).producer).write(producer);
            ptr::addr_of_mut!((*at).item).write(None);
            ptr::addr_of_mut!((*at).pending).write(response::raw::Pending::Empty);
            ptr::addr_of_mut!((*at).phase).write(Phase::Head);
            ptr::addr_of_mut!((*at).tag).write(2);
        }
        ready.into_inner().set(set::Id::at::<1>());
    }

    /// # Safety
    /// Input was consumed and this original slot contains no owned output payload.
    pub unsafe fn status(call: &mut Slot<'_, '_, Self>, code: Code) {
        unsafe {
            Self::write_status(
                NonNull::from(call.get_mut().get_mut()).cast(),
                code,
                Phase::Head,
            )
        };
    }

    /// # Safety
    /// Every owned payload in the original selected row has already been consumed.
    pub(in crate::server) unsafe fn write_status(
        row: NonNull<Self>,
        code: Code,
        phase: Phase<Infallible>,
    ) {
        let at = row.cast::<Status>().as_ptr();
        unsafe {
            ptr::addr_of_mut!((*at).code).write(code);
            ptr::addr_of_mut!((*at).phase).write(phase);
            ptr::addr_of_mut!((*at).tag).write(3);
        }
    }

    /// # Safety
    /// This unchanged original row was selected from its owner's semantic bitmap.
    pub(in crate::server) unsafe fn input(&mut self) -> &mut Input<'d, T> {
        unsafe { &mut (*ptr::from_mut(self).cast::<InputVariant<'d, R, T>>()).input }
    }

    /// # Safety
    /// This original row was selected from its producer bitmap or blocked sweep.
    pub(in crate::server) unsafe fn producer(&mut self) -> &mut Stream<'d, P, Phase<Infallible>> {
        unsafe { &mut *ptr::from_mut(self).cast() }
    }

    /// # Safety
    /// This original row is selected by its native Runtime and owns initialized output.
    pub(in crate::server) unsafe fn output(&mut self) -> &mut State<'d, Infallible, P, Code, T> {
        unsafe { &mut *ptr::from_mut(self).cast() }
    }

    /// # Safety
    /// This original DATA selection still owns its Unary or Stream payload.
    pub(in crate::server) unsafe fn data(
        &mut self,
    ) -> &mut State<'d, Infallible, P, Infallible, T> {
        unsafe { &mut *ptr::from_mut(self).cast() }
    }
}
