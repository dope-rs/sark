use crate::{
    frame::ErrorCode,
    manifold::{
        self,
        requests::{self, Error},
        server::{self, failure, lane::Plan, rotation, session::retire, task::ingress::head},
    },
};
use dope::core::driver::{
    self,
    schedule::{
        app::{self, step},
        clock,
        ready::{self, node::owner},
    },
};
use dope_fiber::task::storage::fixed::schedule::entry;
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    runtime::mux::{auth, router},
    stream::{Recv, Retain},
    wire::stream::Id,
};
use o3::{
    buffer::segments,
    mem::{quota, slot},
};
use sark_core::{
    body::{credit, flow},
    deadline::timeline::Transition,
    duplex::input::PushError,
    life::{self, Event, Mode as _, Outcome},
    manifold::{
        lane,
        stream::Boundary,
        task::{self, app::Spec},
    },
    request, route,
};
use sark_http::field::metadata::section::{state::decode::Head, storage::Bytes};
use std::{convert::Infallible, num::NonZero, ops::ControlFlow, pin::Pin};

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
pub use receiver::Receiver;
pub use reply::Reply;
pub use stream::Stream;
pub use tasks::Tasks;

type Inbound<'d, Q, P> = flow::Receiver<'d, <Q as route::Schema>::Body, (), Infallible, P>;

type Incoming<'d, X, const ID: u8, O> =
    <<X as Plan<'d, ID>>::App as Application<'d, ID>>::Incoming<O>;

type Buffered<'d, Q, P> = slot::Product<
    (),
    (),
    <<Q as route::Schema>::Head as request::Projection<Q>>::Data<Bytes>,
    Inbound<'d, Q, P>,
>;

type Session<'d, X, L, const ID: u8> = server::Session<
    'd,
    <X as Plan<'d, ID>>::App,
    ID,
    L,
    <X as lane::Spec<'d>>::Timers,
    <X as Plan<'d, ID>>::Retention,
>;
type Connections<'scope, 'd, Auth, X, const ID: u8, L> =
    router::Set<'scope, 'd, Auth, Session<'d, X, L, ID>, ID, <X as Plan<'d, ID>>::Recv>;

type TaskParts<'a, 'scope, 'd, X, const ID: u8, O> = (
    Occupied<'a, 'd, <X as Plan<'d, ID>>::App, <X as Plan<'d, ID>>::Retention, ID, O>,
    requests::Id,
    head::Head<'a, 'scope, 'd, <X as Plan<'d, ID>>::Scoped<'scope, ()>, ID>,
);

fn deliver<'d, X, L, A, const ID: u8>(
    conns: Connections<'_, 'd, A, X, ID, L>,
    target: server::Handle<'d, ID>,
    life: &mut X::Mode,
    now: clock::Moment<'d>,
    act: impl for<'a, 's, 'id> FnOnce(
        Option<TaskParts<'a, 's, 'd, X, ID, credit::Stored<'id>>>,
    ) -> ControlFlow<()>,
) where
    X: Plan<'d, ID>,
    X::Recv: Retain<'d>,
    L: rotation::Policy<'d>,
    A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    let handle = target.connection();
    conns.run(handle, |selected| {
        let Ok((state, mut conn)) = selected else {
            let _ = act(None);
            return;
        };
        let id = target.request();
        let flush = state.requests.account.enter(|entries, _ledger| {
            let parts = match entries.entry(id) {
                Ok(entry) => Some((
                    entry,
                    id,
                    head::bind::<X, ID, _>(
                        &mut state.h3,
                        &mut state.deadline,
                        &state.clock,
                        life,
                        &mut conn,
                        handle,
                        now,
                    ),
                )),
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, error.code());
                    None
                }
            };
            act(parts)
        });
        if flush.is_continue() {
            state.flush_h3(life, &mut conn, handle);
        }
        conn.set_ready(state.has_work());
        conn.set_deadline(state.deadline());
    });
}

type Installed<'slot, 'quota, 'd, Task, Flat, const ID: u8, const N: usize> = (
    Task,
    entry::Record<'slot, 'd, Flat, server::Handle<'d, ID>>,
    task::Quota<'quota, N>,
);

pub struct Buffers<'d> {
    pub(super) request: credit::Limits,
    connection: credit::Limits,
    segments: segments::raw::Inbox<'d>,
}

pub struct Data<'d> {
    pub source: Option<segments::raw::Data<'d, (), Infallible>>,
    pub boundary: Boundary,
}

pub trait Application<'d, const ID: u8>: Spec<'d, Target = server::Handle<'d, ID>> {
    type Task;
    type Queued: task::Storage<'d>;

    type Incoming<O: credit::Origin>;

    fn release<O: credit::Origin>(input: Self::Incoming<O>) -> credit::Release<O>;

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

    fn h3_begin<'a, 'scope, G, X>(
        &self,
        head: Head<Self::Plan>,
        root: Input<'a, 'd, X, G, ID, true>,
        ledger: &mut credit::Ledger<'_, G>,
        buffers: &Buffers<'d>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        boundary: Boundary,
    ) where
        Self: 'a,
        G: credit::Origin,
        X: Plan<'d, ID, App = Self>;

    fn push_input<'a, 'scope, G, X>(
        &self,
        input: Receiver<'a, 'd, X, G, ID>,
        ledger: &mut credit::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        data: Data<'d>,
        buffers: &Buffers<'d>,
    ) where
        Self: 'a,
        G: credit::Origin,
        X: Plan<'d, ID, App = Self>,
        X::Recv: Retain<'d>;

    fn finish_input<'a, 'scope, G, X>(
        &self,
        input: Receiver<'a, 'd, X, G, ID>,
        ledger: &mut credit::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) where
        Self: 'a,
        G: credit::Origin,
        X: Plan<'d, ID, App = Self>;

    fn poll_input<'a, 'scope, G, X>(
        self: Pin<&mut Self>,
        input: Receiver<'a, 'd, X, G, ID>,
        ledger: &mut credit::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        Self: 'a,
        G: credit::Origin,
        X: Plan<'d, ID, App = Self>;

    fn drive_tasks<'scope, 'turn, X, L, A>(
        self: Pin<&mut Self>,
        conns: Connections<'scope, 'd, A, X, ID, L>,
        life: &mut X::Mode,
        parent: Option<ready::Target<'d>>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        X: Plan<'d, ID, App = Self>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        A: auth::Mode<'d, ID, Identity = id::Driver<'d>>;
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

pub(in crate::manifold) fn finish_input<'d, 'scope, X: Plan<'d, ID>, const ID: u8>(
    book: &mut Book<'d, X::App, X::Retention, ID>,
    owner: Option<requests::Identity>,
    terminal: Option<Handle<'scope>>,
    app: &X::App,
    native: &mut head::Head<'_, 'scope, 'd, X, ID>,
) {
    book.account.enter(|entries, mut ledger| {
        let Some(mut live) = entries.resolve(owner, true) else {
            let Some(resident) = terminal else {
                return failure::unbound(native.life, native.conn, owner);
            };
            return failure::release(native.conn, resident);
        };
        let id = live.id();
        if native
            .deadline
            .stage(id.entry(), Transition::InputFinished, native.now)
            .is_err()
        {
            return native.close(ErrorCode::Internal);
        }
        use life::exchange::Id;
        let flow = Id::new(native.handle, id.stream_id());
        let entry = &mut live.entry;
        let stopped = matches!(entry, Entry::Stopped);
        if !stopped {
            native.life.observe(Event::InputFinished(flow));
        }
        match entry {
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
                if !stopped {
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
            Entry::Incoming(_) => {
                let input = entry.incoming();
                let receiver = Receiver::take(live, input);
                X::App::finish_input(app, receiver, &mut ledger, native);
            }
            Entry::Duplex(state) => match state.input.finish() {
                Ok(()) => live.wake_if_idle(),
                Err(error) => live.reject_input(Error::from(error).code(), native),
            },
        }
    });
}

pub(in crate::manifold) fn push_input<'d, 'scope, X: Plan<'d, ID>, const ID: u8>(
    book: &mut Book<'d, X::App, X::Retention, ID>,
    owner: Option<requests::Identity>,
    app: &X::App,
    data: Option<segments::raw::Data<'d, (), Infallible>>,
    boundary: Boundary,
    native: &mut head::Head<'_, 'scope, 'd, X, ID>,
) where
    X::Recv: Retain<'d>,
{
    book.account.enter(|entries, mut ledger| {
        let Some(mut live) = entries.resolve(owner, boundary == Boundary::End) else {
            drop(data);
            return failure::unbound(native.life, native.conn, owner);
        };
        use sark_core::body::Error::InputFinished;
        let stopped = match &mut live.entry {
            entry @ Entry::Incoming(_) => {
                let input = entry.incoming();
                let receiver = Receiver::take(live, input);
                return X::App::push_input(
                    app,
                    receiver,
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
                let id = live.id();
                live.wake_if_idle();
                if let Err(code) = native.progress(id, bytes, boundary) {
                    native.close(code);
                }
                return;
            }
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => false,
            Entry::Stopped => true,
            Entry::Reserved => {
                drop(data);
                return live.reject_input(ErrorCode::Message, native);
            }
            _ => {
                drop(data);
                return native.close(ErrorCode::Internal);
            }
        };
        let id = live.id();
        let bytes = data.as_ref().map_or(0, |data| data.len().get());
        drop(data);
        if let Err(error) = native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
        {
            return native.close(error.code());
        }
        if !stopped {
            if let Err(code) = native.progress(id, bytes, boundary) {
                native.close(code);
            }
        } else if boundary == Boundary::End {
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
    });
}
