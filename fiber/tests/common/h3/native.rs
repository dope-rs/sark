use std::{net::SocketAddr, rc::Rc};

use dope::core::control;
use dope_quic::{
    conn::{life::tls::clients::Authority, stream::resident},
    proto::param,
    runtime::endpoint,
    stream::RecvBuffer,
};
use dope_test::harness::peer::{self, udp::Socket};
use sark_core::life::Event;
use sark_h3::manifold::{self, Phase, server};

use crate::common::h3::{
    Client,
    proof::{DIALER, Dispatch, Failure, LISTENER, Shared},
};

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
pub(crate) struct Native<'a, 'd, A, O>
where
    A: server::raw::Application<'d, LISTENER>,
    O: server::Mode<'d, LISTENER>,
{
    #[pin]
    #[app(control)]
    pub(crate) client: endpoint::Endpoint<'d, DIALER, Client<'a>>,
    #[pin]
    #[app(control)]
    pub(crate) server: endpoint::Endpoint<
        'd,
        LISTENER,
        server::Handler<'d, A, O>,
        RecvBuffer<'d, false>,
        endpoint::Run<server::Tasks>,
    >,
    #[dispatcher(state)]
    pub(crate) relay: [(Socket<'a>, SocketAddr); 2],
    #[dispatcher(state)]
    pub(crate) connect: Option<(SocketAddr, Authority, param::Set)>,
    #[dispatcher(state)]
    pub(crate) proof: Rc<Shared<'a>>,
    #[dispatcher(state)]
    pub(crate) phase: u8,
    #[dispatcher(state)]
    pub(crate) stop_before_fin: bool,
    #[dispatcher(state)]
    pub(crate) delivered: bool,
}

impl<'a, 'd, A, O> Native<'a, 'd, A, O>
where
    A: server::raw::Application<'d, LISTENER>,
    O: server::Mode<'d, LISTENER>,
{
    fn coordinate(mut this: native_coord::Fields<'_, 'a, 'd, A, O>) -> control::Flow {
        match Self::try_step(&mut this) {
            Ok(flow) => flow,
            Err(error) => {
                this.proof.fail(error);
                control::Flow::Idle
            }
        }
    }

    fn try_step(
        this: &mut native_coord::Fields<'_, 'a, 'd, A, O>,
    ) -> Result<control::Flow, Failure> {
        let now = this.step.now();
        if let Some((addr, auth, params)) = this.connect.take() {
            this.client
                .connect(now, addr, &auth, params, vec![0x71; 8])
                .map_err(Failure::Connect)?;
        }
        let request = this.proof.read()?.replies.streams[0];
        if *this.phase == 0 && request.is_some() {
            *this.phase = 1;
        }
        let reverse =
            *this.phase == 0 || *this.phase == 3 || (*this.phase == 2 && *this.stop_before_fin);
        let [first, second] = &*this.relay;
        let mut wire = [0; 2048];
        for (input, output) in [(first, second), (second, first)]
            .into_iter()
            .take(1 + usize::from(reverse))
        {
            let (len, from) = match input.0.recv_from(&mut wire) {
                Err(peer::Error::Syscall(error)) if error.is_block() => continue,
                result => result.map_err(Failure::Peer)?,
            };
            assert_eq!(from, input.1);
            assert_eq!(
                output
                    .0
                    .send_to(&wire[..len], output.1)
                    .map_err(Failure::Peer)?,
                len,
            );
        }
        let Some((_, stream)) = request else {
            return Ok(control::Flow::More);
        };
        let client = this
            .client
            .sole()
            .ok_or_else(|| Failure::Scenario("same client connection missing".to_owned()))?;
        let server = this
            .server
            .sole()
            .ok_or_else(|| Failure::Scenario("same server connection missing".to_owned()))?;
        if *this.phase == 1
            && this.proof.read()?.trace.events.iter().any(
                |event| matches!(event, Event::ExchangeRetired(exchange) if exchange.stream() == stream),
            )
        {
            this.server.connections(now).run(server, |conn| {
                    let (state, mut quic) = conn.map_err(Failure::Access)?;
                    assert!(matches!(state.phase(&mut quic, stream).map_err(Failure::Receive)?, Phase::Missing));
                    let recv = quic.registry().resolve_recv(stream).map_err(Failure::Stream)?;
                    assert!(!quic.registry().is_recv_eof(recv), "request FIN was not sent");
                    Ok::<_, Failure>(())
                },
            )?;
            this.client.connections(now).run(client, |conn| {
                    let (link, mut quic) = conn.map_err(Failure::Access)?;
                    assert!(quic.view().try_stopped(stream).map_err(Failure::Stream)?.is_none());
                    let (id, data) = this.proof.write()?.tail(0)?.ok_or_else(|| {
                        Failure::Scenario("unsent tail missing".to_owned())
                    })?;
                    link.h3.send().data(id, data.bytes, data.end()).map_err(Failure::Send)?;
                    link.h3.egress().settle_scope(&mut quic).map_err(Failure::Flush)?;
                    Ok::<_, Failure>(())
                },
            )?;
            *this.phase = 2;
        } else if *this.phase == 2 {
            let eof = this.server.connections(now).run(server, |conn| {
                    let (state, mut quic) = conn.map_err(Failure::Access)?;
                    assert!(!quic.view().output().lifecycle.state.is_closing(), "late DATA closed the connection");
                    let recv = quic.registry().resolve_recv(stream).map_err(Failure::Stream)?;
                    if !quic.registry().is_recv_eof(recv) || quic.view().has_events() {
                        return Ok(false);
                    }
                    assert!(matches!(state.phase(&mut quic, stream).map_err(Failure::Receive)?, Phase::Missing));
                    if let Some(handle) = quic.registry().handle(stream) {
                        let released = handle.try_release(&mut quic)
                            .map_err(|error| Failure::Receive(manifold::Error::Stale(error)))?;
                        assert!(
                            matches!(released, resident::Release::Vacant),
                            "request EOF binding: unbound={}, slot={:?}",
                            matches!(released, resident::Release::Unbound),
                            released.slot(),
                        );
                    }
                    Ok::<_, Failure>(true)
                },
            )?;
            if eof {
                *this.delivered = true;
                this.client.connections(now).run(client, |conn| {
                    let (link, mut quic) = conn.map_err(Failure::Access)?;
                    link.try_send(this.proof, &mut quic, Dispatch::AfterFailure)
                })?;
                *this.phase = 3;
            }
        }
        Ok(control::Flow::More)
    }
}
