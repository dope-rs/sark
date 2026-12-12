//! QUIC mux handler that drives generated HTTP/3 tasks.
use dope_quic::runtime::mux::{Disposition, handler::Change};
use std::{marker, net::SocketAddr, num::NonZero, pin::Pin};

use dope::{
    core::{
        driver::{result::SubmitCause, route, schedule, schedule::clock},
        io::datagram::{ReceiveError, Residency},
    },
    manifold::network::datagram::send,
};
use dope_quic::{
    conn::{id, scope, stream::BoundEvent, wire::ingress::events},
    errors::{self, detail::Diagnostic},
    runtime::{
        mux,
        mux::handler::{self, Observe, writable},
    },
    rustls,
    stream::{Retain, release, send::admit},
    wire::stream::Id,
};
use o3::{buffer::hold::evidence, depot::arena::slab::key};
use sark_core::{
    deadline::control,
    duplex,
    life::{
        self,
        endpoint::{Event, Mode, Outcome, Snapshot},
        session::{self, report::Scope},
    },
    manifold::task::app::Spec,
};
use sark_http::{field::metadata::block, payload::compress::dynamic::hash};
use schedule::ready::task::owner;

use crate::{
    frame, manifold,
    manifold::{
        owners, requests,
        server::{self, Session, failure, lane, rotation, startup, task},
    },
};
use task::receive;

pub(super) mod mode;
pub(super) mod tasks;

type Lane<'d, R, O, E, B, const ID: u8> =
    lane::Bundle<'d, R, O, <E as control::Policy<'d, key::Handle<requests::Tag>>>::State, B, ID>;

#[pin_project::pin_project(!Unpin)]
pub struct Handler<'d, R: Spec<'d>, O, L = session::Disabled, E = control::Disabled> {
    #[pin]
    pub(super) router: R,
    observer: O,
    config: startup::Setup,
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
        mut config: startup::Setup,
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
                    failure::Packet::endpoint(observer, failure::Endpoint::Submit(*error));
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
    R: server::raw::Application<'d, ID>,
    O: server::Mode<'d, ID>,
    L: rotation::Policy<'d>,
    E: control::Policy<'d, key::Handle<requests::Tag>>,
    B: Retain<'d>,
{
    type Connection = Session<'d, R, ID, L, E::State, O::Retention>;
    type Writable = writable::Off;

    const ESTABLISHED: bool = true;
    const CLOSING: bool = <O as life::Mode<id::Handle<id::Driver<'d>, ID>, Id>>::ENABLED;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Self::Connection, handler::Rejected> {
        let view = self.as_ref().project_ref();
        let session = match Session::try_new(view.config, view.deadline, view.seed.clone()) {
            Ok(session) => session,
            Err(error) => {
                self.project()
                    .observer
                    .external(Scope::Connection(handle), &error);
                manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
                return Err(handler::Rejected);
            }
        };
        if let Err(cause) = server::raw::Application::register(
            self.as_ref().project_ref().router,
            owner::Owner::from(handle),
        ) {
            life::Mode::diagnostic(self.project().observer, &cause);
            manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
            return Err(handler::Rejected);
        }
        life::Mode::observe(self.project().observer, life::Event::SessionOpened(handle));
        Ok(session)
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut Self::Connection,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(now) => {
                let this = self.project();
                let started = 'start: {
                    let owner = match state.h3.bind_scope(&mut conn) {
                        Ok(scope) => scope.owner(),
                        Err(error) => break 'start Err(error),
                    };
                    for identity in state.requests.entries.reserved() {
                        let bound = match owner.bind(&conn, identity.local()) {
                            Ok(bound) => bound,
                            Err(error) => break 'start Err(error.into()),
                        };
                        if let Err(error) = conn.sender().try_prepare(bound) {
                            break 'start Err(error.into());
                        }
                    }
                    state
                        .h3
                        .egress()
                        .start_with(&mut conn, owner, this.observer, handle)
                };
                let (_, report) = match started {
                    Ok(report) => report,
                    Err(error) => {
                        this.observer.external(Scope::Connection(handle), &error);
                        manifold::close_connection_scoped(&mut conn, error.code());
                        return Disposition::Accept;
                    }
                };
                state.account(report);
                if let Err(error) =
                    rotation::State::try_open(&mut state.rotation, this.lifetime, now)
                {
                    this.observer.external(Scope::Connection(handle), &error);
                    manifold::close_connection_scoped(&mut conn, frame::ErrorCode::Internal);
                    return Disposition::Accept;
                }
                conn.set_deadline(state.deadline());
                life::Mode::observe(this.observer, life::Event::SessionEstablished(handle));
                conn.set_ready(state.has_work());
            }
            Change::Closing => {
                life::Mode::observe(self.project().observer, life::Event::SessionClosing(handle));
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        state: &'scope mut Self::Connection,
        mut conn: scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: BoundEvent<'scope>,
        now: clock::Moment<'d>,
    ) -> mux::Disposition {
        let this = self.project();
        receive::accept::<READY, Lane<'d, R, O, E, B, ID>, L, ID>(
            state,
            this.router,
            this.observer,
            &mut conn,
            handle,
            manifold::Notification::resident(event),
            now,
        )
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
            server::raw::Application::try_retire(this.router.as_ref(), owner::Owner::from(handle))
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

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<handler::SocketEvent<'event, id::Driver<'d>, ID>>> {
        (match interest {
            handler::Interest::Transmit | handler::Interest::Socket => true,
            handler::Interest::Queued | handler::Interest::Flight | handler::Interest::Endpoint => <O as Mode<
                id::Domain<id::Driver<'d>, ID>,
                send::Owner<'d, route::KeyTag<ID>>,
            >>::ENABLED,
        })
        .then_some(self)
    }
}

impl<'event, 'd, R, O, L, E, const ID: u8> Observe<handler::SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: server::raw::Application<'d, ID>,
    O: server::Mode<'d, ID>,
    L: rotation::Policy<'d>,
    E: control::Policy<'d, key::Handle<requests::Tag>>,
{
    fn observe(self, event: handler::SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            handler::SocketEvent::Transmit(error) => {
                let (conn, error) = error.into_parts();
                self.project()
                    .observer
                    .external(Scope::Connection(conn), &error);
            }
            handler::SocketEvent::Receive(endpoint, error) => {
                let observer = self.project().observer;
                if matches!(error, ReceiveError::Submit(error)
            if error.cause() == SubmitCause::IdentityExhausted)
                {
                    failure::Packet::endpoint(observer, failure::Endpoint::Receive(error));
                }
                Mode::observe(observer, Event::Receive { endpoint, error });
            }
            handler::SocketEvent::Rejected(_, error) => {
                self.project()
                    .observer
                    .endpoint(failure::Endpoint::Rejected(error));
            }
            handler::SocketEvent::Accepted(endpoint, owner, _, bytes, shape) => {
                let (count, split) = match shape {
                    handler::Shape::Plain => (NonZero::<usize>::MIN, false),
                    handler::Shape::Segmented {
                        datagrams: count, ..
                    } => (count, true),
                };
                Mode::observe(
                    self.project().observer,
                    Event::Accepted {
                        endpoint,
                        owner: send::Owner::Queued(owner),
                        bytes,
                        datagrams: count,
                        segmented: split,
                    },
                );
            }
            handler::SocketEvent::Transferred(endpoint, queued, flight) => {
                Mode::observe(
                    self.project().observer,
                    Event::Transferred {
                        endpoint,
                        from: send::Owner::Queued(queued),
                        to: send::Owner::Flight(flight),
                    },
                );
            }
            handler::SocketEvent::Settled(_, owner, _, outcome, payload, _) => {
                self.settled::<ID>(owner, outcome, payload.len());
            }
            handler::SocketEvent::Opened(endpoint) => {
                Mode::observe(self.project().observer, Event::Opened(endpoint));
            }
            handler::SocketEvent::Finalized(endpoint, receive) => {
                let snapshot = Snapshot {
                    receive_capacity_bytes: receive.map(Residency::capacity),
                    receive_resident_bytes: receive.map(Residency::resident),
                };
                let observer = self.project().observer;
                Mode::observe(observer, Event::Audit { endpoint, snapshot });
                Mode::observe(observer, Event::Closed(endpoint));
            }
        }
    }
}

impl<'d, R, O, L, E, const ID: u8> release::Observer<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: Spec<'d>,
    O: server::Mode<'d, ID>,
{
    type Mode = O::Retention;
    const ENABLED: bool = <O as life::Mode<id::Handle<id::Driver<'d>, ID>, Id>>::ENABLED;

    fn release(
        &mut self,
        handle: id::Handle<id::Driver<'d>, ID>,
        charge: <Self::Mode as evidence::Mode>::Projection,
        source: admit::Source,
        cause: release::Cause,
    ) {
        release::Observer::release(
            &mut owners::Projection::new(self.as_mut().project().observer, handle),
            (),
            charge,
            source,
            cause,
        );
    }
}

impl<'peer, 'd, R, O, L, E, const ID: u8>
    events::Certificate<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: Spec<'d>,
    O: server::Mode<'d, ID>,
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &SocketAddr,
        error: &rustls::Error,
    ) {
        self.as_mut()
            .project()
            .observer
            .endpoint(failure::Endpoint::Certificate(error));
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<&'peer SocketAddr> + '_)> {
        Some(self)
    }
}

impl<'d, R, O, L, E> events::Packet<&SocketAddr> for Pin<&mut Handler<'d, R, O, L, E>>
where
    R: Spec<'d>,
    O: failure::Packet,
{
    fn packet(&mut self, from: &SocketAddr, len: usize, error: &Diagnostic) {
        failure::Packet::diagnostic(self.as_mut().project().observer, *from, len, error);
    }
}
