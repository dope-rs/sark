//! QUIC mux handler that drives generated HTTP/3 tasks.
use std::{marker, net::SocketAddr, pin::Pin};

use dope::{
    core::{
        driver::{result::SubmitCause, route, schedule, schedule::clock},
        io::datagram::{ReceiveError, Residency},
    },
    manifold::network::datagram::{RejectCause, send},
};
use dope_quic::{
    conn::{id, scope, stream::BoundEvent},
    errors,
    runtime::{mux, mux::handler},
    stream::{self, Retain},
    wire::stream::Id,
};
use o3::buffer::hold::evidence;
use sark_core::{
    duplex,
    life::{
        self,
        endpoint::{Event, Mode, Outcome, Snapshot},
        session,
    },
    manifold::task::app::Spec,
};
use sark_http::{field::metadata::block, payload::compress::dynamic::hash};
use schedule::ready::task::owner;

use crate::{
    frame, manifold,
    manifold::{
        owners,
        server::{self, deadline, failure, rotation, task},
    },
};
use task::receive;

pub(super) mod mode;
pub(super) mod tasks;

#[pin_project::pin_project(!Unpin)]
pub struct Handler<'d, R: Spec<'d>, O, L = session::Disabled, E = deadline::Disabled> {
    #[pin]
    pub(super) router: R,
    observer: O,
    config: server::Setup,
    seed: hash::Seed,
    lifetime: L,
    deadline: E,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}
impl<'d, R, M, L, E> Handler<'d, R, M, L, E>
where
    R: Spec<'d>,
{
    pub fn new(
        router: R,
        mut config: server::Setup,
        observer: M,
        lifetime: L,
        deadline: E,
        seed: hash::Seed,
    ) -> Self {
        match <R as duplex::Application<'d>>::CONNECT {
            block::Connect::Disabled => {}
            block::Connect::Enabled => config.protocol.set_connect(),
        }
        Self {
            router,
            observer,
            config,
            seed,
            lifetime,
            deadline,
            driver: marker::PhantomData,
        }
    }
    fn accept<'scope, const ID: u8, const FLUSH: bool, B>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut server::Session<'d, R, ID, L, E::State, M::Retention>,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: BoundEvent<'scope>,
        now: clock::Moment<'d>,
    ) -> mux::Disposition
    where
        L: rotation::Policy<'d>,
        E: deadline::Policy<'d>,
        R: server::Application<'d, ID>,
        M: server::Mode<'d, ID>,
        B: Retain<'d>,
    {
        let this = self.project();
        let result = receive::accept::<FLUSH, R, M, L, E::State, ID, B>(
            state,
            this.router,
            this.observer,
            &mut conn,
            handle,
            manifold::Notification::resident(event),
            now,
        );
        conn.sync_deadline(state.deadline());
        conn.set_ready(state.has_work());
        result
    }

    fn settled<const ID: u8>(
        self: Pin<&mut Self>,
        owner: send::Owner<'d, route::KeyTag<ID>>,
        outcome: &send::Outcome,
        bytes: usize,
    ) where
        M: server::Mode<'d, ID>,
    {
        let observer = self.project().observer;
        let outcome = match outcome {
            send::Outcome::Sent(bytes) => Outcome::Sent { bytes: *bytes },
            send::Outcome::Failed(errno) | send::Outcome::GsoFailed(errno) => {
                Outcome::Failed { errno: *errno }
            }
            send::Outcome::Submit(error) => {
                if error.cause() == SubmitCause::IdentityExhausted {
                    failure::Sink::failure(observer, failure::Event::Submit(*error));
                }
                Outcome::Submit(*error)
            }
            send::Outcome::Shutdown => Outcome::Shutdown,
        };
        Mode::observe(
            observer,
            Event::Settled {
                owner,
                bytes,
                outcome,
            },
        );
    }
}

impl<'d, R, O, L, E, const ID: u8, B> handler::Handler<'d, ID, B, id::Driver<'d>>
    for Handler<'d, R, O, L, E>
where
    R: server::Application<'d, ID>,
    O: server::Mode<'d, ID>,
    L: rotation::Policy<'d>,
    E: deadline::Policy<'d>,
    B: Retain<'d>,
{
    type Connection = server::Session<'d, R, ID, L, E::State, O::Retention>;
    type Writable = handler::writable::Off;

    const ESTABLISHED: bool = true;
    const STREAMS: bool = true;
    const CLOSING: bool = <O as life::Mode<id::Handle<id::Driver<'d>, ID>, Id>>::ENABLED;
    const SOCKET: bool = true;
    const ENDPOINT: bool =
        <O as Mode<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, route::KeyTag<ID>>>>::ENABLED;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<Self::Connection> {
        let view = self.as_ref().project_ref();
        let session = match server::Session::try_new(view.config, view.deadline, view.seed.clone())
        {
            Ok(session) => session,
            Err(error) => {
                failure::Sink::failure(
                    self.project().observer,
                    failure::Event::Create {
                        conn: handle,
                        error: &error,
                    },
                );
                manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
                return None;
            }
        };
        if let Err(cause) = server::Application::register(
            self.as_ref().project_ref().router,
            owner::Owner::from(handle),
        ) {
            life::Mode::diagnostic(self.project().observer, &cause);
            manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
            return None;
        }
        life::Mode::observe(self.project().observer, life::Event::SessionOpened(handle));
        Some(session)
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut Self::Connection,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) {
        let this = self.project();
        let started = 'start: {
            let owner = match state.h3.bind_scope(&mut conn) {
                Ok(scope) => scope.owner(),
                Err(error) => break 'start Err(error),
            };
            for identity in state.requests.entries.reserved() {
                let bound = match conn.bind_resident(owner, identity.local()) {
                    Ok(bound) => bound,
                    Err(error) => break 'start Err(error.into()),
                };
                if let Err(error) = conn.try_prepare(bound) {
                    break 'start Err(error.into());
                }
            }
            state
                .h3
                .egress()
                .start_with(&mut conn, this.observer, handle)
        };
        let report = match started {
            Ok(report) => report,
            Err(error) => {
                this.observer.failure(failure::Event::Connection {
                    conn: handle,
                    error: &error,
                });
                manifold::close_connection_scoped(&mut conn, error.code());
                return;
            }
        };
        state.account(report);
        if let Err(error) = rotation::State::try_open(&mut state.rotation, this.lifetime, now) {
            this.observer.failure(failure::Event::Connection {
                conn: handle,
                error: &error,
            });
            manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
            return;
        }
        conn.sync_deadline(state.deadline());
        life::Mode::observe(this.observer, life::Event::SessionEstablished(handle));
        conn.set_ready(state.has_work());
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut Self::Connection,
        conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: BoundEvent<'scope>,
        now: clock::Moment<'d>,
    ) -> mux::Disposition {
        self.accept::<ID, true, B>(state, conn, handle, event, now)
    }

    fn early_stream<'scope>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut Self::Connection,
        conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: BoundEvent<'scope>,
        now: clock::Moment<'d>,
    ) -> mux::Disposition {
        self.accept::<ID, false, B>(state, conn, handle, event, now)
    }

    fn closing<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) {
        life::Mode::observe(self.project().observer, life::Event::SessionClosing(handle));
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        state: Self::Connection,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) {
        let mut this = self.project();
        let snapshot = state.cancel_owned(this.router.as_mut(), this.observer, handle);
        if let Err(cause) =
            server::Application::try_retire(this.router.as_ref(), owner::Owner::from(handle))
        {
            life::Mode::diagnostic(this.observer, &cause);
        }
        if let Some(observer) = life::Mode::observer(this.observer) {
            life::Observer::audit(observer, handle, snapshot.wire_bytes(0));
            life::Observer::observe(observer, life::Event::SessionClosed(handle));
        }
    }

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        failure::Packet::receive(self.project().observer, from, len, error);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, ID>) {
        let (conn, error) = error.into_parts();
        self.project()
            .observer
            .failure(failure::Event::Transmit { conn, error });
    }

    fn rejected(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, ID>, error: RejectCause) {
        self.project()
            .observer
            .failure(failure::Event::Rejected(error));
    }

    fn receive_error(
        self: Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, ID>,
        error: ReceiveError,
    ) {
        let observer = self.project().observer;
        if matches!(error, ReceiveError::Submit(error)
            if error.cause() == SubmitCause::IdentityExhausted)
        {
            failure::Sink::failure(observer, failure::Event::Receive(error));
        }
        Mode::observe(observer, Event::Receive { endpoint, error });
    }

    fn accepted(
        self: Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, ID>,
        owner: send::owners::Queued<'d, route::KeyTag<ID>>,
        _: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        let (datagrams, segmented) = match shape {
            handler::Shape::Plain => (std::num::NonZero::<usize>::MIN, false),
            handler::Shape::Segmented { datagrams, .. } => (datagrams, true),
        };
        Mode::observe(
            self.project().observer,
            Event::Accepted {
                endpoint,
                owner: send::Owner::Queued(owner),
                bytes,
                datagrams,
                segmented,
            },
        );
    }

    fn transferred(
        self: Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, ID>,
        queued: send::owners::Queued<'d, route::KeyTag<ID>>,
        flight: send::owners::Flight<'d, route::KeyTag<ID>>,
    ) {
        Mode::observe(
            self.project().observer,
            Event::Transferred {
                endpoint,
                from: send::Owner::Queued(queued),
                to: send::Owner::Flight(flight),
            },
        );
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        owner: send::owners::Queued<'d, route::KeyTag<ID>>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.settled::<ID>(send::Owner::Queued(owner), outcome, payload.len());
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        owner: send::owners::Flight<'d, route::KeyTag<ID>>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.settled::<ID>(send::Owner::Flight(owner), outcome, payload.len());
    }

    fn opened(self: Pin<&mut Self>, endpoint: id::Domain<id::Driver<'d>, ID>) {
        Mode::observe(self.project().observer, Event::Opened(endpoint));
    }

    fn finalized(
        self: Pin<&mut Self>,
        endpoint: id::Domain<id::Driver<'d>, ID>,
        receive: Option<Residency>,
    ) {
        let snapshot = Snapshot {
            receive_capacity_bytes: receive.map(Residency::capacity),
            receive_resident_bytes: receive.map(Residency::resident),
        };
        let observer = self.project().observer;
        Mode::observe(observer, Event::Audit { endpoint, snapshot });
        Mode::observe(observer, Event::Closed(endpoint));
    }
}

impl<'d, R, O, L, E, const ID: u8> stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: Spec<'d>,
    O: server::Mode<'d, ID>,
{
    type Mode = O::Retention;

    fn release(
        &mut self,
        handle: id::Handle<id::Driver<'d>, ID>,
        charge: <Self::Mode as evidence::Mode>::Projection,
        source: stream::send::admit::Source,
        cause: stream::release::Cause,
    ) {
        stream::release::Sink::release(
            &mut owners::Projection::new(self.as_mut().project().observer, handle),
            (),
            charge,
            source,
            cause,
        );
    }
}

impl<'peer, 'd, R, O, L, E, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: Spec<'d>,
    O: server::Mode<'d, ID>,
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        error: &dope_quic::rustls::Error,
    ) {
        self.as_mut()
            .project()
            .observer
            .failure(failure::Event::Certificate(error));
    }

    fn diagnostic(
        &mut self,
        from: &'peer SocketAddr,
        len: usize,
        error: &errors::detail::Diagnostic,
    ) {
        failure::Packet::diagnostic(self.as_mut().project().observer, *from, len, error);
    }
}
