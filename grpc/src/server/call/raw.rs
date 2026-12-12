use crate::{
    Code, encode, message,
    protocol::request,
    server::{
        OUTPUT, SETS,
        config::{self, Limits},
        input::Input,
        output::Phase,
        runtime::state,
    },
};
use o3::depot::{
    self,
    index::set,
    map::keyed::exact::phase,
    queue::{indexed::lanes::entry, pool},
};
use o3::{base::cell::region, mem::slot};
use sark_core::manifold::{
    schedule::{self, LANES},
    stream::Boundary,
};
use sark_h2::{server::response, stream::Key};
use std::{
    convert::Infallible,
    mem::MaybeUninit,
    ptr::{self, NonNull},
};

type Row<'d, R> =
    State<'d, R, <R as Application<'d>>::Producer, Code, <R as Application<'d>>::Trailers>;
#[repr(transparent)]
pub struct Reply<'id, 'a, 'd, A: Application<'d>>(
    pub(in crate::server) region::Value<region::Identity<'id>, slot::Vacant<'a, Row<'d, A>>>,
);
type Ready<'id, 'a> = region::Value<
    region::Identity<'id>,
    set::Entry<&'a set::State<config::Call, usize, SETS>, config::Call, usize, SETS>,
>;
type Io<'id, 'a, 'd> = region::Value<region::Identity<'id>, &'a mut state::raw::Io<'d>>;
type Frame<'frame, 'call, 'd, T> = (
    pool::Front<'frame, message::Frame<'d>, ()>,
    slot::Occupied<'call, Input<'d, T>>,
);

fn single<'a, 'd, T>(
    mut frames: pool::raw::Lane<'a, message::Frame<'d>>,
    retained: T,
) -> Result<(pool::Front<'a, message::Frame<'d>, ()>, T), Code> {
    if frames.count().get() != 1 {
        drop(retained);
        frames.clear();
        return Err(Code::InvalidArgument);
    }
    // SAFETY: this exclusive lane retains its one initialized head.
    Ok(unsafe { depot::raw::Project::<(), pool::Head>::project((frames, retained), ()) })
}

/// # Safety
/// Consume each completed call and leave its original slot initialized.
pub unsafe trait Application<'d>: Sized {
    type Producer: Iterator;
    type Trailers: Default + From<crate::metadata::Decoded>;

    fn route(head: request::Head) -> Result<Self, Code>;

    /// # Safety
    /// The slot contains completed Input from the same IO and ready row.
    /// Consume Input once and initialize the slot before returning.
    unsafe fn respond_call<'id>(
        call: Reply<'id, '_, 'd, Self>,
        ready: Ready<'id, '_>,
        io: Io<'id, '_, 'd>,
        limits: &Limits,
    );
}

// SAFETY: business code runs while Input is still initialized. Its result alone
// determines the next state of the same row, before the old route is dropped.
unsafe impl<'d, S: super::Service> Application<'d> for S {
    type Producer = encode::Protobuf<S::Stream>;
    type Trailers = ();

    fn route(head: request::Head) -> Result<Self, Code> {
        S::route(head)
    }

    unsafe fn respond_call<'id>(
        mut call: Reply<'id, '_, 'd, Self>,
        mut ready: Ready<'id, '_>,
        mut io: Io<'id, '_, 'd>,
        limits: &Limits,
    ) {
        let index = ready.get_mut().index().raw();
        let store = &mut io.get_mut().input;
        let frames = unsafe { depot::raw::Project::project(&mut store.messages, index) };
        let row = unsafe { call.request() };
        let outcome = single(frames, ())
            .and_then(|(front, ())| unsafe { row.route.assume_init_ref() }.respond(front.pop()));
        let route = unsafe { row.route.assume_init_read() };
        let input = unsafe { slot::raw::Init::assume_init(slot::Vacant::new(&mut row.input)) };
        store.used -= input.charge;
        drop(input);
        let result = match outcome {
            Ok(super::Response::Unary(value)) => unsafe {
                call.unary(&mut io, &encode::Protobuf(value), limits)
            },
            Ok(super::Response::Stream(producer)) => {
                unsafe { call.stream(encode::Protobuf(producer), ready) };
                Ok(())
            }
            Err(code) => Err(code),
        };
        if let Err(code) = result {
            unsafe { call.status(code) };
        }
        drop(route);
    }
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
    route: MaybeUninit<R>,
    input: MaybeUninit<Input<'d, T>>,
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
    pub(in crate::server) fn begin(
        mut vacant: entry::raw::Slot<'_, Key, Self, LANES, phase::Vacant>,
        route: R,
        limit: usize,
        boundary: Boundary,
    ) where
        T: Default,
    {
        let target = vacant
            .as_mut_ptr()
            .cast::<InputVariant<'d, R, T>>()
            .as_ptr();
        // SAFETY: the vacancy has the Input variant's repr(C) layout. Publish its tag last.
        unsafe {
            let input = (*target).input.as_mut_ptr();
            (&raw mut (*input).deframer).write(message::Deframer::new(limit));
            (&raw mut (*input).charge).write(0);
            (&raw mut (*input).boundary).write(boundary);
            (&raw mut (*input).trailers).write(T::default());
            (*target).route.write(route);
            (&raw mut (*target).tag).write(0);
            vacant.assume_init();
        }
    }

    pub(in crate::server) fn reject(
        mut vacant: entry::raw::Slot<'_, Key, Self, LANES, phase::Vacant>,
        code: Code,
    ) {
        // SAFETY: this vacancy owns the unpublished payload. write_status initializes it in place.
        unsafe {
            Self::write_status(vacant.as_mut_ptr(), code, Phase::Head);
            vacant
                .assume_init()
                .move_to_back(schedule::WorkClass::Control.ready_lane());
        }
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
        unsafe {
            (*ptr::from_mut(self).cast::<InputVariant<'d, R, T>>())
                .input
                .assume_init_mut()
        }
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

impl<'id, 'd, R: Application<'d>> Reply<'id, '_, 'd, R> {
    fn slot(&mut self) -> &mut MaybeUninit<Row<'d, R>> {
        self.0.get_mut().get_mut()
    }

    unsafe fn request(&mut self) -> &mut InputVariant<'d, R, R::Trailers> {
        // SAFETY: the caller retains the published Input tag. Each payload has independent ownership.
        unsafe { &mut *self.slot().as_mut_ptr().cast() }
    }

    /// # Safety
    /// The selected original slot still contains Input and its route has not been taken.
    /// Consume the route exactly once before complete or take.
    pub unsafe fn route(&mut self) -> R {
        unsafe { self.request().route.assume_init_read() }
    }

    /// # Safety
    /// This original Input remains initialized. End the loan before complete or take.
    pub unsafe fn trailers(&mut self) -> &mut R::Trailers {
        unsafe { &mut self.request().input.assume_init_mut().trailers }
    }

    unsafe fn frame<'call, 'frame>(
        &'call mut self,
        ready: &mut Ready<'id, '_>,
        io: &'frame mut Io<'id, '_, 'd>,
    ) -> Result<Frame<'frame, 'call, 'd, R::Trailers>, Code> {
        // SAFETY: the completed semantic turn retained this exact Input and its empty DATA lane.
        let input =
            unsafe { slot::raw::Init::assume_init(slot::Vacant::new(&mut self.request().input)) };
        let io = io.get_mut();
        io.input.used -= input.charge;
        let index = ready.get_mut().index().raw();
        let frames = unsafe { depot::raw::Project::project(&mut io.input.messages, index) };
        single(frames, input)
    }

    /// # Safety
    /// Original call, ready and IO select completed Input whose route was taken.
    /// Consume Input and detached owners once; initialize output before Application returns or parent Drop.
    pub unsafe fn complete<M>(
        &mut self,
        ready: &mut Ready<'id, '_>,
        io: &mut Io<'id, '_, 'd>,
    ) -> Result<M, Code>
    where
        M: prost::Message + Default,
    {
        let (front, input) = unsafe { self.frame(ready, io)? };
        let decoded = M::decode(front.get().cursor()).map_err(|_error| Code::Internal);
        drop(input);
        drop(front.pop());
        decoded
    }

    /// # Safety
    /// Original call, ready and IO select completed Input whose route was taken.
    /// Consume Input and detached owners once; initialize output before Application returns or parent Drop.
    pub unsafe fn take(
        &mut self,
        ready: &mut Ready<'id, '_>,
        io: &mut Io<'id, '_, 'd>,
    ) -> Result<crate::message::Frame<'d>, Code> {
        let (front, input) = unsafe { self.frame(ready, io)? };
        drop(input);
        Ok(front.pop())
    }

    /// # Safety
    /// Input was consumed from this original slot and IO. Failed encoding leaves
    /// Empty Pending, so the same slot can receive Status without another destructor.
    pub unsafe fn unary<I: encode::raw::Payload>(
        &mut self,
        io: &mut Io<'id, '_, 'd>,
        value: I,
        limits: &Limits,
    ) -> Result<(), Code> {
        let at = self.slot().as_mut_ptr().cast::<UnaryVariant<'d>>();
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
    pub unsafe fn stream(&mut self, producer: R::Producer, ready: Ready<'id, '_>) {
        let at = self.slot().as_mut_ptr().cast::<Stream<'d, R::Producer>>();
        unsafe {
            ptr::addr_of_mut!((*at).producer).write(producer);
            ptr::addr_of_mut!((*at).item).write(None);
            ptr::addr_of_mut!((*at).pending).write(response::raw::Pending::Empty);
            ptr::addr_of_mut!((*at).phase).write(Phase::Head);
            ptr::addr_of_mut!((*at).tag).write(2);
        }
        ready.into_inner().set(set::Id::at::<OUTPUT>());
    }

    /// # Safety
    /// Input was consumed and this original slot contains no owned output payload.
    pub unsafe fn status(&mut self, code: Code) {
        unsafe { Row::<R>::write_status(NonNull::from(self.slot()).cast(), code, Phase::Head) };
    }
}
