use sark_h3::manifold::server::task::ingress::head;
use std::{net::SocketAddr, rc::Rc};

use dope::core::control;
use dope_quic::{
    conn::{life::tls::clients::Authority, stream::resident},
    proto::param,
    runtime::endpoint,
    stream::RecvBuffer,
};
use dope_test::harness::peer::{self as native, udp::Socket};
use sark_core::life::Event;
use sark_h3::manifold::{Phase, server};

use super::{
    Client,
    proof::{DIALER, Dispatch, LISTENER, Shared},
};

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
pub(crate) struct Native<'a, 'd, A, O>
where
    A: head::Application<'d, LISTENER>,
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
    pub(crate) forward: Socket<'static>,
    #[dispatcher(state)]
    pub(crate) reverse: Socket<'static>,
    #[dispatcher(state)]
    pub(crate) client_address: SocketAddr,
    #[dispatcher(state)]
    pub(crate) server_address: SocketAddr,
    #[dispatcher(state)]
    pub(crate) relay_address: SocketAddr,
    #[dispatcher(state)]
    pub(crate) connect: Option<(Authority, param::Set)>,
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
    A: head::Application<'d, LISTENER>,
    O: server::Mode<'d, LISTENER>,
{
    fn coordinate(mut this: native_coord::Fields<'_, 'a, 'd, A, O>) -> control::Flow {
        let now = this.step.now();
        if let Some((auth, params)) = this.connect.take() {
            this.client
                .connect(now, *this.relay_address, &auth, params, vec![0x71; 8])
                .expect("client connection");
        }
        let request = this.proof.read().expect("proof").replies.streams[0];
        if *this.phase == 0 && request.is_some() {
            *this.phase = 1;
        }
        let mut wire = [0; 2048];
        match this.forward.recv_from(&mut wire) {
            Err(native::Error::Syscall(error)) if error.is_block() => {}
            received => {
                let (len, from) = received.expect("client packet");
                assert_eq!(from, *this.client_address);
                assert_eq!(
                    this.reverse
                        .send_to(&wire[..len], *this.server_address)
                        .expect("forward packet"),
                    len,
                );
            }
        }
        if *this.phase == 0 || *this.phase == 3 || (*this.phase == 2 && *this.stop_before_fin) {
            match this.reverse.recv_from(&mut wire) {
                Err(native::Error::Syscall(error)) if error.is_block() => {}
                received => {
                    let (len, from) = received.expect("server packet");
                    assert_eq!(from, *this.server_address);
                    assert_eq!(
                        this.forward
                            .send_to(&wire[..len], *this.client_address)
                            .expect("reverse packet"),
                        len,
                    );
                }
            }
        }
        let Some((_, stream)) = request else {
            return control::Flow::More;
        };
        let client_id = this.client.sole().expect("same client connection");
        let server_id = this.server.sole().expect("same server connection");
        if *this.phase == 1
            && this.proof.read().expect("proof").trace.events.iter().any(
                |event| matches!(event, Event::ExchangeRetired(exchange) if exchange.stream() == stream),
            )
        {
            this.server.select_application(now, server_id).expect("server scope").run(
                |state, mut quic| {
                    assert!(matches!(state.phase(&mut quic, stream).expect("request phase"), Phase::Missing));
                    let recv = quic.resolve_recv(stream).expect("receive identity");
                    assert!(!quic.is_recv_eof(recv), "request FIN was not sent");
                },
            );
            this.client.select_application(now, client_id).expect("client scope").run(
                |link, mut quic| {
                    assert!(quic.view().stopped(stream).expect("send identity").is_none());
                    let (id, data) = this.proof.write().expect("proof").tail(0)
                        .expect("tail").expect("unsent tail");
                    link.h3.send().data(id, data.bytes, data.body_boundary()).expect("late DATA");
                    link.h3.egress().settle_scope(&mut quic).expect("late DATA queue");
                },
            );
            *this.phase = 2;
        } else if *this.phase == 2 {
            let eof = this.server.select_application(now, server_id).expect("server scope").run(
                |state, mut quic| {
                    assert!(!quic.view().is_closing(), "late DATA closed the connection");
                    let recv = quic.resolve_recv(stream).expect("receive identity");
                    if !quic.is_recv_eof(recv) {
                        return false;
                    }
                    assert!(matches!(state.phase(&mut quic, stream).expect("request phase"), Phase::Missing));
                    if let Some(handle) = quic.resident_handle(stream) {
                        let released = quic.try_release(handle).expect("resident identity");
                        assert!(
                            matches!(released, resident::Release::Vacant),
                            "request EOF binding: unbound={}, slot={:?}",
                            matches!(released, resident::Release::Unbound),
                            released.slot(),
                        );
                    }
                    true
                },
            );
            if eof {
                *this.delivered = true;
                this.client.select_application(now, client_id).expect("followup scope").run(
                    |link, mut quic| {
                        link.try_send(this.proof, &mut quic, Dispatch::AfterFailure).expect("capacity reused");
                    },
                );
                *this.phase = 3;
            }
        }
        control::Flow::More
    }
}
