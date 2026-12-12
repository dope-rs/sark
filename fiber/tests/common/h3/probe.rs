use std::{cell, convert::Infallible, fmt, net::SocketAddr, rc};

use dope::{core::driver::route, manifold::network::datagram::send};
use dope_quic::{
    conn::id,
    errors::{self, detail::Diagnostic},
    wire::stream::Id,
};
use o3::buffer::hold::{self, evidence};
use sark_core::{
    body::credit,
    life,
    life::{
        audit, endpoint, exchange,
        mode::{Disabled, Observed},
        session::report::{Cause, Event, Report, Scope, Sink},
    },
};
use sark_h3::{
    conn::{self, options},
    manifold::server::{self, failure},
};
use sark_http::owner::{Change, Effect, cause};

use crate::common::h3::proof::{
    ConnKey, Failure, LISTENER, Metric, Readiness, Shared, connection_key,
};

#[derive(Clone)]
pub struct Probe<'a, D>(pub(crate) rc::Rc<Shared<'a>>, pub(crate) D);

pub struct Stream<'a, D> {
    pub probe: Probe<'a, D>,
    pub charge: &'a cell::Cell<Option<hold::Charge>>,
}

impl<C: Copy, S: Copy, D> life::Mode<C, S> for Stream<'_, D> {
    const ENABLED: bool = false;
    type Retention = evidence::Off;
    type Observer = Infallible;
    type Body<'a>
        = credit::Disabled
    where
        Self: 'a,
        C: 'a,
        S: 'a;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        None
    }

    fn observe(&mut self, event: life::Event<C, S>) {
        if let life::Event::ResponseOwnership(effect) = event
            && effect.change() == Change::StagingAcquired(cause::Acquire::StreamChunk)
        {
            assert_eq!(self.charge.replace(Some(effect.charge())), None);
        }
    }

    fn body<'a>(&'a mut self, _: exchange::Id<C, S>) -> Self::Body<'a>
    where
        C: 'a,
        S: 'a,
    {
        credit::Disabled::new()
    }
}

impl<E, T, D> endpoint::Mode<E, T> for Stream<'_, D> {
    const ENABLED: bool = false;
    type Observer = Infallible;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        None
    }
}

impl<D> failure::Packet for Stream<'_, D> {
    fn diagnostic(&mut self, from: SocketAddr, len: usize, error: &Diagnostic) {
        failure::Packet::diagnostic(&mut self.probe, from, len, error);
    }

    fn receive(&mut self, from: SocketAddr, len: usize, error: errors::Receive) {
        failure::Packet::receive(&mut self.probe, from, len, error);
    }

    fn endpoint(&mut self, event: failure::Endpoint<'_>) {
        failure::Packet::endpoint(&mut self.probe, event);
    }
}

impl<'a, I: Copy, D: Fn(&dyn fmt::Debug), const ID: u8> Report<id::Handle<I, ID>, Id, conn::Error>
    for Stream<'a, D>
{
    type Sink = Probe<'a, D>;

    fn sink(&mut self) -> Option<&mut Self::Sink> {
        Some(&mut self.probe)
    }
}

impl<'d, D: Fn(&dyn fmt::Debug), const ID: u8> server::Mode<'d, ID> for Stream<'_, D> {}

impl<D> Probe<'_, D> {
    pub fn no_fields(self) -> Result<Observed<Self>, Failure> {
        self.0.write()?.network.protocol.ingress.field_section_bytes = 0;
        Ok(Observed::new(self))
    }

    pub fn block_uni(self) -> Result<Observed<Self>, Failure> {
        {
            let mut proof = self.0.write()?;
            let params = &mut proof.network.connect[0].params;
            *params = params
                .to_builder()
                .stream_uni(0)
                .try_build()
                .map_err(Failure::Params)?;
            assert_eq!(params.flow().stream_uni().get(), 0);
        }
        Ok(Observed::new(self))
    }

    pub fn limit_uni(self, streams: u64) -> Result<Disabled<Self>, Failure> {
        {
            let mut proof = self.0.write()?;
            if streams == 1 {
                proof.network.protocol.qpack.decoder.table_bytes = 1024;
            }
            let params = &mut proof.network.connect[0].params;
            *params = params
                .to_builder()
                .uni_count(streams)
                .try_build()
                .map_err(Failure::Params)?;
        }
        Ok(Disabled(self))
    }

    pub fn qpack(self) -> Result<Observed<Self>, Failure> {
        {
            let mut proof = self.0.write()?;
            proof.network.protocol.qpack.decoder = options::Decode {
                table_bytes: 1024,
                blocked_streams: 1,
            };
            let params = &mut proof.network.connect[0].params;
            *params = params
                .to_builder()
                .local_bidi(640)
                .try_build()
                .map_err(Failure::Params)?;
        }
        Ok(Observed::new(self))
    }
}

impl<D> failure::Packet for Probe<'_, D> {
    fn diagnostic(&mut self, from: SocketAddr, len: usize, error: &Diagnostic) {
        self.0.fail(Failure::Scenario(format!(
            "E2E QUIC packet from {from}, {len} bytes: {error:?}",
        )));
    }

    fn receive(&mut self, from: SocketAddr, len: usize, error: errors::Receive) {
        self.0.fail(Failure::Scenario(format!(
            "E2E QUIC packet from {from}, {len} bytes: {error:?}",
        )));
    }

    fn endpoint(&mut self, event: failure::Endpoint<'_>) {
        match event {
            failure::Endpoint::Certificate(_) => self.0.reject(),
            failure::Endpoint::Rejected(error) => self.0.fail(Failure::Rejected(error)),
            failure::Endpoint::Receive(error) => self.0.fail(Failure::Socket(error)),
            failure::Endpoint::Submit(error) => self.0.fail(Failure::Submit(error)),
        }
    }
}

impl<I: Copy, D: Fn(&dyn fmt::Debug), const ID: u8> Report<id::Handle<I, ID>, Id, conn::Error>
    for Probe<'_, D>
{
    type Sink = Self;

    fn sink(&mut self) -> Option<&mut Self> {
        Some(self)
    }
}

impl<I: Copy, D: Fn(&dyn fmt::Debug), const ID: u8> Sink<id::Handle<I, ID>, Id, conn::Error>
    for Probe<'_, D>
{
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, id::Handle<I, ID>, Id, conn::Error, A>,
    ) {
        let (scope, error): (_, &dyn fmt::Debug) = match &event {
            Event::Failure(scope, Cause::Protocol(error)) => (*scope, error),
            Event::Failure(scope, Cause::External(error)) => (*scope, error),
            Event::Failure(scope, Cause::Deadline(phase)) => (*scope, phase),
            Event::Closed(..) => return,
        };
        match scope {
            Scope::Construction => self
                .0
                .fail(Failure::Scenario(format!("E2E H3 setup: {error:?}"))),
            Scope::Connection(conn) => {
                self.1(error);
                let expected = self.0.read().map(|proof| {
                    proof
                        .requests
                        .iter()
                        .zip(&proof.replies.streams)
                        .any(|(request, stream)| {
                            request.expect.connection_closed
                                && stream.is_some_and(|(owner, _)| owner == connection_key(conn))
                        })
                });
                match expected {
                    Ok(true) => {}
                    Ok(false) => self
                        .0
                        .fail(Failure::Scenario(format!("E2E H3 connection: {error:?}"))),
                    Err(error) => self.0.fail(error),
                }
            }
            Scope::Exchange(exchange) => {
                let (conn, stream) = (exchange.connection(), exchange.stream());
                self.1(error);
                let expected = self.0.read().map(|proof| {
                    proof
                        .slot(connection_key(conn), stream)
                        .is_some_and(|slot| proof.requests[slot].expect.error.is_some())
                });
                match expected {
                    Ok(true) => {}
                    Ok(false) => self.0.fail(Failure::Scenario(format!(
                        "unexpected response failure on stream {}: {error:?}",
                        stream.get(),
                    ))),
                    Err(error) => self.0.fail(error),
                }
            }
        }
    }
}

pub(crate) fn project_exchange<I: Copy, const ID: u8>(
    exchange: exchange::Id<id::Handle<I, ID>, Id>,
) -> exchange::Id<ConnKey, Id> {
    exchange::Id::new(connection_key(exchange.connection()), exchange.stream())
}

pub(crate) fn project_event<I: Copy, const ID: u8>(
    event: life::Event<id::Handle<I, ID>, Id>,
) -> life::Event<ConnKey, Id> {
    use sark_core::life::Event;

    match event {
        Event::SessionOpened(conn) => Event::SessionOpened(connection_key(conn)),
        Event::SessionEstablished(conn) => Event::SessionEstablished(connection_key(conn)),
        Event::ExchangeOpened(exchange) => Event::ExchangeOpened(project_exchange(exchange)),
        Event::HeadAdmitted(exchange) => Event::HeadAdmitted(project_exchange(exchange)),
        Event::PreAdmissionReserved {
            exchange,
            bytes,
            chunks,
        } => Event::PreAdmissionReserved {
            exchange: project_exchange(exchange),
            bytes,
            chunks,
        },
        Event::PreAdmissionReleased {
            exchange,
            bytes,
            chunks,
        } => Event::PreAdmissionReleased {
            exchange: project_exchange(exchange),
            bytes,
            chunks,
        },
        Event::RequestOwnerAcquired { exchange, charge } => Event::RequestOwnerAcquired {
            exchange: project_exchange(exchange),
            charge,
        },
        Event::RequestOwnerScopeClosed(exchange) => {
            Event::RequestOwnerScopeClosed(project_exchange(exchange))
        }
        Event::InputFinished(exchange) => Event::InputFinished(project_exchange(exchange)),
        Event::BuildReady(exchange) => Event::BuildReady(project_exchange(exchange)),
        Event::TaskAdmitted(exchange) => Event::TaskAdmitted(project_exchange(exchange)),
        Event::TaskPollPending(exchange) => Event::TaskPollPending(project_exchange(exchange)),
        Event::TaskPollReady(exchange) => Event::TaskPollReady(project_exchange(exchange)),
        Event::TaskCancelled(exchange) => Event::TaskCancelled(project_exchange(exchange)),
        Event::ResponseCommitted {
            exchange,
            body_bytes: bytes,
            charge,
            linked,
        } => Event::ResponseCommitted {
            exchange: project_exchange(exchange),
            body_bytes: bytes,
            charge,
            linked,
        },
        Event::ResponseBodyCopied {
            exchange,
            read,
            written,
            cause,
        } => Event::ResponseBodyCopied {
            exchange: project_exchange(exchange),
            read,
            written,
            cause,
        },
        Event::ResponseOwnership(effect) => Event::ResponseOwnership(Effect::new(
            project_exchange(*effect.key()),
            effect.charge(),
            effect.change(),
        )),
        Event::Terminal { exchange, outcome } => Event::Terminal {
            exchange: project_exchange(exchange),
            outcome,
        },
        Event::ExchangeDeadlineExpired { exchange, phase } => Event::ExchangeDeadlineExpired {
            exchange: project_exchange(exchange),
            phase,
        },
        Event::ExchangeRetired(exchange) => Event::ExchangeRetired(project_exchange(exchange)),
        Event::SessionClosing(conn) => Event::SessionClosing(connection_key(conn)),
        Event::SessionClosed(conn) => Event::SessionClosed(connection_key(conn)),
    }
}

impl<'d, D: Fn(&dyn fmt::Debug)> life::Observer<id::Handle<id::Driver<'d>, LISTENER>, Id>
    for Probe<'_, D>
{
    fn observe(&mut self, event: life::Event<id::Handle<id::Driver<'d>, LISTENER>, Id>) {
        let mut proof = match self.0.write() {
            Ok(proof) => proof,
            Err(error) => return self.0.fail(error),
        };
        let ready = proof.cancel.request.is_some_and(|cancel| {
            matches!(
                (cancel.readiness, event),
                (Readiness::ExchangeOpened, life::Event::ExchangeOpened(_))
                    | (Readiness::HeadAdmitted, life::Event::HeadAdmitted(_))
                    | (Readiness::TaskPollPending, life::Event::TaskPollPending(_))
            ) || (cancel.readiness == Readiness::StreamPending
                && matches!(event, life::Event::TaskPollPending(_))
                && proof.stream.polls.get() >= 3)
                || match (cancel.readiness, event) {
                    (Readiness::TaskPollReady(slot), life::Event::TaskPollReady(exchange)) => {
                        proof.replies.streams.get(slot).is_some_and(|stream| {
                            *stream
                                == Some((connection_key(exchange.connection()), exchange.stream()))
                        })
                    }
                    _ => false,
                }
        });
        if ready {
            proof.cancel.ready = true;
        }
        if let life::Event::ExchangeRetired(exchange) = event
            && proof.cancel.issued
            && proof
                .replies
                .streams
                .first()
                .copied()
                .flatten()
                .is_some_and(|(conn, stream)| {
                    connection_key(exchange.connection()) == conn && exchange.stream() == stream
                })
        {
            proof.cancel.retired = true;
        }
        if let life::Event::SessionClosing(conn) = event {
            let conn = connection_key(conn);
            for slot in 0..proof.requests.len() {
                if proof.requests[slot].expect.connection_closed
                    && proof.replies.streams[slot].is_some_and(|(owner, _)| owner == conn)
                {
                    proof.replies.error_ok[slot] = true;
                    proof.replies.finished[slot] = true;
                }
            }
            proof.stop_done();
        }
        proof.trace.events.push(project_event(event));
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.1(cause);
    }

    fn audit(&mut self, conn: id::Handle<id::Driver<'d>, LISTENER>, snapshot: audit::Snapshot) {
        let mut proof = match self.0.write() {
            Ok(proof) => proof,
            Err(error) => return self.0.fail(error),
        };
        proof.trace.audits.push((connection_key(conn), snapshot));
    }
}

impl<'d, D>
    endpoint::Observer<
        id::Domain<id::Driver<'d>, LISTENER>,
        send::Owner<'d, route::KeyTag<LISTENER>>,
    > for Probe<'_, D>
{
    fn observe(
        &mut self,
        event: endpoint::Event<
            id::Domain<id::Driver<'d>, LISTENER>,
            send::Owner<'d, route::KeyTag<LISTENER>>,
        >,
    ) {
        use endpoint::Event;

        let mut proof = match self.0.write() {
            Ok(proof) => proof,
            Err(error) => return self.0.fail(error),
        };
        match event {
            Event::Opened(_) => proof.network.endpoint.opened = true,
            Event::Receive { error, .. } => {
                proof.fail(Failure::Scenario(format!("UDP receive failed: {error:?}")))
            }
            Event::Accepted { bytes, .. } => {
                let endpoint = &mut proof.network.endpoint;
                let Some(owners) = endpoint.owners.checked_add(1) else {
                    let count = endpoint.owners;
                    return proof.fail(Failure::Counter(Metric::OwnerAcquire, count, 1));
                };
                let Some(total) = endpoint.bytes.checked_add(bytes) else {
                    let count = endpoint.bytes;
                    return proof.fail(Failure::Counter(Metric::BytesAcquire, count, bytes));
                };
                endpoint.owners = owners;
                endpoint.bytes = total;
            }
            Event::Transferred { .. } => {}
            Event::Settled { bytes, .. } => {
                let endpoint = &mut proof.network.endpoint;
                let Some(owners) = endpoint.owners.checked_sub(1) else {
                    let count = endpoint.owners;
                    return proof.fail(Failure::Counter(Metric::OwnerRelease, count, 1));
                };
                let Some(total) = endpoint.bytes.checked_sub(bytes) else {
                    let count = endpoint.bytes;
                    return proof.fail(Failure::Counter(Metric::BytesRelease, count, bytes));
                };
                endpoint.owners = owners;
                endpoint.bytes = total;
            }
            Event::Audit { snapshot, .. } => {
                proof.network.endpoint.receive_quiescent = snapshot
                    .receive_resident_bytes
                    .map(|bytes| bytes.into_raw() == 0);
                proof.network.endpoint.audited = true;
            }
            Event::Closed(_) => proof.network.endpoint.closed = true,
        }
    }
}
