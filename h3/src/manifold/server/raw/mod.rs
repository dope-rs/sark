use crate::{
    frame::ErrorCode,
    manifold::{
        self, Phase,
        requests::{self, Error},
        server::{self, deadline, failure, rotation, session::retire, task::ingress::head},
    },
};
use dope::core::driver::{
    self,
    schedule::{
        app::{self, step},
        ready::{self, task::owner},
    },
};
use dope::core::executor::task::storage::fixed::schedule;
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    runtime::mux::{auth, router},
    stream::{Recv, Retain, release},
    wire::stream::Id,
};
use o3::{
    buffer::{resident, segments, storage},
    mem::{self, quota, slot},
};
use sark_core::{
    body::{credit, flow},
    deadline::timeline::Transition,
    decode,
    duplex::input::PushError,
    life::{self, Event, Outcome},
    manifold::{
        stream::Boundary,
        task::{self, app::Spec},
    },
    request, route,
};
use sark_http::field::metadata::section::{state::decode::Head, storage::Bytes};
use std::{
    convert::Infallible, marker::PhantomData, mem::MaybeUninit, num::NonZero, ops::ControlFlow,
    pin::Pin, ptr,
};

mod body;
mod duplex;
mod input;
mod occupied;
mod receiver;
mod reply;
mod stream;
mod tasks;

pub use body::Body;
pub use duplex::Duplex;
pub use input::Input;
pub use occupied::Occupied;
pub(in crate::manifold) use occupied::{Book, Entry};
use occupied::{Payload, Reserved, Slot};
pub use receiver::Receiver;
pub use reply::Reply;
pub use stream::Stream;
pub use tasks::Tasks;

type Inbound<'d, Q, P> = flow::raw::Receiver<'d, <Q as route::Schema>::Body, (), Infallible, P>;

type BodyParts<'a, 'd, A, M, O, const ID: u8, T> =
    (Input<'a, 'd, A, M, O, ID>, credit::raw::Loan<T, O>);

type Buffered<'d, T, Q, P> = decode::raw::Buffered<
    T,
    <<Q as route::Schema>::Head as request::Projection<Q>>::Data<Bytes>,
    Inbound<'d, Q, P>,
>;

type Selected<'plane, 'turn, 'd, Q, Case, const ID: u8> =
    schedule::raw::Item<'plane, 'turn, 'd, Q, server::Handle<'d, ID>, server::Handle<'d, ID>, Case>;
type Connections<'scope, 'd, Auth, A, const ID: u8, L, E, M, B> =
    router::Set<'scope, 'd, Auth, server::Session<'d, A, ID, L, E, M>, ID, B>;

type Installed<'slot, 'quota, 'd, Task, Flat, Case, const ID: u8, const N: usize> = (
    Task,
    schedule::raw::Record<
        'slot,
        'd,
        Flat,
        server::Handle<'d, ID>,
        schedule::raw::Attached<'slot, 'd, server::Handle<'d, ID>>,
        Case,
    >,
    task::Quota<'quota, N>,
);

pub struct Buffers<'d> {
    pub(super) request: credit::Limits,
    connection: credit::Limits,
    segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

pub struct Data<'d> {
    pub source: Option<segments::raw::Data<'d, (), Infallible>>,
    pub boundary: Boundary,
}

pub trait Application<'d, const ID: u8>: Spec<'d, Target = server::Handle<'d, ID>> {
    type Task;
    type Queued: task::Storage<'d>;

    type Incoming;

    fn release<O: credit::Origin>(
        input: credit::raw::Loan<slot::Occupied<'_, Self::Incoming>, O>,
    ) -> credit::Release<O>;

    fn register(
        self: Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: owner::Scope<Self::Target>) -> bool;

    fn discard_task(self: Pin<&mut Self>, task: Self::Task) -> ControlFlow<()>;

    fn resume(self: Pin<&mut Self>, task: &Self::Task) -> ControlFlow<()>;

    fn h3_begin<'a, 'scope, G, O, D, B>(
        &self,
        head: Head<Self::Plan>,
        root: Input<'a, 'd, Self, O::Retention, G, ID, true>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        buffers: &Buffers<'d>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        boundary: Boundary,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: deadline::State<'d>,
        B: Recv;

    fn push_input<'a, 'scope, G, O, D, B>(
        &self,
        input: Receiver<'a, 'd, Self, O::Retention, G, ID>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        data: Data<'d>,
        buffers: &Buffers<'d>,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: deadline::State<'d>,
        B: Retain<'d>;

    fn finish_input<'a, 'scope, G, O, D, B>(
        &self,
        input: Receiver<'a, 'd, Self, O::Retention, G, ID>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: deadline::State<'d>,
        B: Recv;

    fn poll_input<'a, 'scope, G, O, D, B>(
        self: Pin<&mut Self>,
        input: Receiver<'a, 'd, Self, O::Retention, G, ID>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: deadline::State<'d>,
        B: Recv;

    fn drive_tasks<'scope, 'turn, O, L, E, B, A>(
        self: Pin<&mut Self>,
        conns: Connections<'scope, 'd, A, Self, ID, L, E, O::Retention, B>,
        life: &mut O,
        parent: Option<ready::Target<'d>>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: deadline::State<'d>,
        B: Retain<'d>,
        A: auth::Mode<'d, ID, Identity = id::Driver<'d>>;
}

pub(in crate::manifold) unsafe fn stop<I, C, D, T, R, B>(entry: *mut Entry<I, C, D, T, R, B>) {
    unsafe { entry.cast::<Entry>().write(Entry::Stopped) };
}

pub(in crate::manifold) unsafe fn take_slot<'a, I, C, D, T, R, B, V>(
    entry: *mut Entry<I, C, D, T, R, B>,
    value: &'a mut V,
) -> slot::Occupied<'a, V> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<V>>();
    unsafe {
        stop(entry);
        slot::raw::Vacant::new(&mut *value).assume_init()
    }
}

unsafe fn withdraw<I, C, D, T, R, B, V>(entry: *mut Entry<I, C, D, T, R, B>, field: *mut V) -> V {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

pub(in crate::manifold) fn stop_stream<'scope, 'd, B: Recv, const ID: u8, const SEND: bool>(
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    resident: Handle<'scope>,
    stream: Id,
) {
    use dope_quic::errors::Code;
    use dope_quic::wire::stream::Direction;
    if !SEND || !matches!(stream.direction(), Direction::Bidi) {
        return;
    }
    let code = ErrorCode::RequestCancelled;
    let app = Code::from_u16(code.wire_code());
    if let Err(error) = conn.sender().try_stop(resident, app) {
        let error: manifold::Error = error.into();
        manifold::close_connection_scoped(conn, error.code());
    }
}

pub(in crate::manifold) unsafe fn vacant<'a, T>(tag: *mut u8) -> slot::raw::Vacant<'a, T> {
    let value = unsafe { ptr::addr_of_mut!((*tag.cast::<Payload<MaybeUninit<T>>>()).value) };
    unsafe { slot::raw::Vacant::new(&mut *value) }
}

pub(in crate::manifold) fn finish_input<'d, 'scope, O, D, B, A: Application<'d, ID>, const ID: u8>(
    book: &mut Book<'d, A, O::Retention, ID>,
    owner: Option<requests::Identity>,
    index: Option<u32>,
    app: &A,
    native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
) where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: release::Mode>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    D: deadline::State<'d>,
    B: Recv,
{
    let Some(mut live) = book.entries.resolve(owner, index, true) else {
        return failure::unbound(native.life, native.conn, owner, index);
    };
    let id = live.id();
    if let Err(error) = native
        .deadline
        .transition(id, Transition::InputFinished, native.now)
    {
        return native.close(error.code());
    }
    book.body_credit.scope(|mut ledger| {
        use life::exchange::Id;
        let flow = Id::new(native.handle, id.stream_id());
        let phase = live.entry.get().entry.phase();
        if phase != Phase::Stopped {
            native.life.observe(Event::InputFinished(flow));
        }
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Reserved | Entry::Stopped => {
                live.remove();
                let retired = retire::removed(
                    native.h3,
                    native.deadline,
                    native.now,
                    native.conn,
                    id,
                    false,
                );
                if phase == Phase::Reserved {
                    flow.retire(native.life, Outcome::Cancelled);
                }
                if let Err(code) = retired {
                    native.close(code);
                }
            }
            Entry::Active(_)
            | Entry::Streaming(_)
            | Entry::Initial(..)
            | Entry::Chunk(..)
            | Entry::FinalChunk(..)
            | Entry::Finishing
            | Entry::Response(_)
            | Entry::Closing(_)
            | Entry::Responding(_) => {}
            Entry::Incoming(input) => {
                let input = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let input = unsafe { input.into_slot() };
                let root = Input {
                    live,
                    slot,
                    origin: PhantomData,
                };
                A::finish_input(app, Receiver { root, body: input }, &mut ledger, native);
            }
            Entry::Duplex(state) => match state.input.finish() {
                Ok(()) => live.wake_if_idle(),
                Err(error) => live.reject_input(Error::from(error).code(), native),
            },
        }
    });
}

pub(in crate::manifold) fn push_input<'d, 'scope, O, D, B, A: Application<'d, ID>, const ID: u8>(
    book: &mut Book<'d, A, O::Retention, ID>,
    owner: Option<requests::Identity>,
    index: Option<u32>,
    app: &A,
    data: Option<segments::raw::Data<'d, (), Infallible>>,
    boundary: Boundary,
    native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
) where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: release::Mode>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    D: deadline::State<'d>,
    B: Retain<'d>,
{
    let Some(mut live) = book
        .entries
        .resolve(owner, index, boundary == Boundary::End)
    else {
        drop(data);
        return failure::unbound(native.life, native.conn, owner, index);
    };
    let id = live.id();
    book.body_credit.scope(|mut ledger| {
        use sark_core::body::Error::InputFinished;
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Incoming(receiver) => {
                let receiver = unsafe { ledger.bind_mut(receiver) };
                unsafe { stop(place) };
                let receiver = unsafe { receiver.into_slot() };
                let root = Input {
                    live,
                    slot,
                    origin: PhantomData,
                };
                A::push_input(
                    app,
                    Receiver {
                        root,
                        body: receiver,
                    },
                    &mut ledger,
                    native,
                    Data {
                        source: data,
                        boundary,
                    },
                    &book.buffers,
                );
            }
            Entry::Duplex(state) => {
                let bytes = data.as_ref().map_or(0, |data| data.len().get());
                if let Err(rejected) = state.input.push(data, boundary) {
                    let (input, error) = match rejected {
                        PushError::Finished(input) => (input, Error::Body(InputFinished)),
                        PushError::Buffer(rejected) => {
                            let (input, cause) = rejected.into_parts();
                            (input, Error::Segments(cause))
                        }
                    };
                    drop(input);
                    return live.reject_input(error.code(), native);
                }
                live.wake_if_idle();
                if let Err(code) = native.progress(id, bytes, boundary) {
                    native.close(code);
                }
            }
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => {
                let bytes = data.as_ref().map_or(0, |data| data.len().get());
                drop(data);
                if let Err(error) = native
                    .h3
                    .ingress()
                    .consumed(native.conn, id.stream_id(), bytes)
                {
                    return native.close(error.code());
                }
                if let Err(code) = native.progress(id, bytes, boundary) {
                    native.close(code);
                }
            }
            Entry::Stopped => {
                let bytes = data.as_ref().map_or(0, |data| data.len().get());
                drop(data);
                if let Err(error) = native
                    .h3
                    .ingress()
                    .consumed(native.conn, id.stream_id(), bytes)
                {
                    return native.close(error.code());
                }
                if boundary == Boundary::End {
                    live.remove();
                    if let Err(code) = retire::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(code);
                    }
                }
            }
            Entry::Reserved => {
                drop(data);
                live.reject_input(ErrorCode::Message, native);
            }
            _ => {
                drop(data);
                native.close(ErrorCode::Internal);
            }
        }
    });
}
