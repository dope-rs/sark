pub mod common;

use dope_test::harness::Executor;
use common::conn::{
    bridge::Pair,
    native::{CODE, Native, Receiver},
};
use dope::core::{
    driver::{
        route::Id,
        settings::{self, claim::Needs},
    },
    executor::{
        drive::{self, clock},
        session::PROPAGATE,
    },
    io::datagram::payload::Len,
};
use dope_quic::{
    config::keys::Identity,
    conn::{
        life::{options::Security, tls::clients::Authority},
        stream::resident,
    },
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
    wire::stream::Direction,
};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Reports};
use sark_h3::{
    conn::{
        event::{Event, Origin},
        io::Step,
    },
    manifold::{self, server::startup},
};
use sark_http::field::metadata::block;
use std::{net::SocketAddr, num::NonZero};

#[test]
fn preserves_first_terminal() {
    let identity = Identity::from_seed(&[0x71; 32]).expect("identity");
    let bind = SocketAddr::from(([127, 0, 0, 1], 0));
    let mut peer = Identity::client(identity.public_key()).expect("client TLS");
    peer.alpn_protocols = vec![b"h3".to_vec()];
    let auth = Authority::try_new((peer, bind.ip())).expect("client authority");
    let mut tls = identity.server().expect("server TLS");
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let h3 = startup::Setup::try_new(Default::default()).expect("H3 limits");
    let (options, config) = h3
        .transport(NonZero::<usize>::MIN, Security::default())
        .expect("server transport");
    let params = Pair::try_config().expect("client options").params().clone();
    let client = client::Plan::<1, receive::Retained>::new(bind, config).expect("client plan");
    let server = server::Plan::<2>::new(bind, tls, options, config).expect("server plan");
    let server = startup::Plan::native(server, h3)
        .expect("native server")
        .endpoint;
    let claims = (client.as_ref(), server.as_ref());
    let config = Needs::from_tree(&claims)
        .expect("claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(128_u32).expect("receive buffers"),
            Len::try_from(2048).expect("packet size"),
        )))
        .expect("driver config");
    let mut reports = Reports::new(config, [Id::fixed::<1>(), Id::fixed::<2>()]);
    Executor((), config)
        .try_run(
            &mut reports,
            |core, (cli_mem, srv_mem): &mut (_, _), seed| {
                let (routes, _) = seed.split().1.split();
                let (routes, cli_key) = routes.split();
                let (_, srv_key) = routes.split();
                let (server, client) = {
                    let driver = core.driver();
                    let server = server
                        .bind(
                            Receiver::new(
                                manifold::Session::<_, block::Plan>::new().expect("server H3"),
                            ),
                            driver,
                            srv_key.rank::<2>(),
                            srv_mem,
                        )
                        .expect("server bind");
                    let client = client
                        .bind(
                            Receiver::new(manifold::Session::new().expect("client H3")),
                            driver,
                            cli_key.rank::<1>(),
                            cli_mem,
                        )
                        .expect("client bind");
                    (server, client)
                };
                let peer = server.local_addr();
                PROPAGATE
                    .run(core, Native { client, server }, TIMEOUT, |app| {
                        let mut phase = 0_u8;
                        let mut original = None;
                        let mut connect = Some((peer, auth, params));
                        let bound: clock::Bound<clock::Span> = TIMEOUT.into();
                        while phase != 4 {
                            let mut turn = app.turn(bound)?;
                            let outcome = 'step: {
                                let Some((mut ends, step)) = turn.step() else {
                                    break 'step Ok(());
                                };
                                let now = step.now();
                                if let Some((peer, auth, params)) = connect.take() {
                                    ends.client
                                        .connect(now, peer, &auth, params, vec![0x71; 8])
                                        .expect("native connect");
                                }
                                assert!(!ends.client.handler().certificate_failed);
                                if let Some(error) = ends.client.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                assert!(!ends.server.handler().generation_changed);
                                assert!(!ends.server.handler().certificate_failed);
                                if let Some(error) = ends.server.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                if !ends.client.handler().ready || !ends.server.handler().ready {
                                    break 'step Ok(());
                                }
                                let client = ends.client.sole().expect("native client");
                                let server = ends.server.sole().expect("native server");
                                match phase {
                                    0 => {
                                        ends.client.connections(now).run(client, |link| {
                                            let (_, mut quic) = link.expect("client scope");
                                            let handle = quic
                                                .sender()
                                                .open_handle(Direction::Uni)
                                                .expect("peer uni");
                                            original = Some(handle.local());
                                            assert!(matches!(
                                                handle.try_release(&mut quic),
                                                Ok(resident::Release::Vacant)
                                            ));
                                            let send = quic
                                                .registry()
                                                .resolve_send(handle.id())
                                                .expect("peer send");
                                            quic.sender()
                                                .send(send, &[0x21])
                                                .expect("first STREAM");
                                        });
                                        phase = 1;
                                    }
                                    1 => {
                                        let Some((id, key)) = ends.server.handler().first else {
                                            break 'step Ok(());
                                        };
                                        let key = key.expect("native Readable generation");
                                        ends.server.connections(now).run(server, |link| {
                                            let (_, mut quic) =
                                                link.expect("server pre-admission stop");
                                            let handle = quic
                                                .registry()
                                                .handle_key(key)
                                                .expect("first STREAM resident");
                                            assert!(matches!(
                                                handle.try_release(&mut quic),
                                                Ok(resident::Release::Vacant)
                                            ));
                                            let recv = quic
                                                .registry()
                                                .resolve_recv(id)
                                                .expect("peer receiver");
                                            quic.sender()
                                                .stop(recv, CODE)
                                                .expect("peer STOP_SENDING");
                                        });
                                        phase = 2;
                                    }
                                    2 => {
                                        let Some((id, code, key)) = ends.client.handler().terminal
                                        else {
                                            break 'step Ok(());
                                        };
                                        let original = original.expect("original local uni");
                                        assert_eq!(id, original.id());
                                        assert_eq!(key, Some(original.key()));
                                        assert_eq!(code, CODE);
                                        phase = 3;
                                    }
                                    3 => {
                                        let original = original.expect("original local uni");
                                        let pending =
                                            ends.client.connections(now).run(client, |link| {
                                                let (_, quic) = link.expect("client ACK scope");
                                                assert!(
                                                    quic.view().output().lifecycle.state.is_ready()
                                                );
                                                quic.view()
                                                    .try_stopped(original.id())
                                                    .expect("stopped sender")
                                            });
                                        if let Some(code) = pending {
                                            assert_eq!(code, CODE);
                                            break 'step Ok(());
                                        }
                                        let Some((id, code, key)) = ends.server.handler().terminal
                                        else {
                                            break 'step Ok(());
                                        };
                                        assert_eq!(Some((id, key)), ends.server.handler().first);
                                        assert_eq!(code, CODE);
                                        let key = key.expect("native Reset generation");
                                        ends.server.connections(now).run(server, |link| {
                                            let (h3, mut quic) =
                                                link.expect("server consume scope");
                                            assert!(
                                                quic.view().output().lifecycle.state.is_ready()
                                            );
                                            assert!(quic.registry().handle_key(key).is_some());
                                            let event = h3
                                                .ingress()
                                                .consume(&mut quic, |event| {
                                                    matches!(
                                                        event,
                                                        Event::Reset {
                                                            stream_id: seen,
                                                            error_code: code,
                                                            origin: Origin::Transport,
                                                            ..
                                                        } if *seen == id && *code == CODE
                                                    )
                                                })
                                                .expect("later-scope reset");
                                            assert!(matches!(event, Step::Item(true)));
                                            assert!(matches!(
                                                h3.ingress()
                                                    .consume(&mut quic, Event::completion)
                                                    .expect("empty after reset"),
                                                Step::Idle
                                            ));
                                            assert!(quic.registry().handle_key(key).is_none());
                                        });
                                        ends.client.connections(now).run(client, |link| {
                                            let (h3, mut quic) =
                                                link.expect("client consume scope");
                                            assert!(
                                                quic.registry()
                                                    .handle_key(original.key())
                                                    .is_some()
                                            );
                                            let event = h3
                                                .ingress()
                                                .consume(&mut quic, |event| {
                                                    matches!(
                                                        event,
                                                        Event::Stopped {
                                                            stream_id: seen,
                                                            error_code: code,
                                                            origin: Origin::Transport
                                                        } if *seen == original.id() && *code == CODE
                                                    )
                                                })
                                                .expect("later-scope stopped");
                                            assert!(matches!(event, Step::Item(true)));
                                            assert!(matches!(
                                                h3.ingress()
                                                    .consume(&mut quic, Event::completion)
                                                    .expect("empty after stopped"),
                                                Step::Idle
                                            ));
                                            assert!(
                                                quic.registry()
                                                    .handle_key(original.key())
                                                    .is_none()
                                            );
                                        });
                                        assert_eq!(ends.server.handler().terminals, 1);
                                        assert_eq!(ends.client.handler().terminals, 1);
                                        phase = 4;
                                    }
                                    _ => break 'step Ok(()),
                                }
                                Ok(())
                            };
                            let _ = turn.finish()?;
                            if let Err(error) = outcome {
                                return Ok(Err(error));
                            }
                        }
                        Ok::<_, drive::Error>(Ok(()))
                    })
                    .expect("session retirement")
                    .expect("native drive")
                    .expect("native terminal sequence");
            },
        )
        .expect("driver retirement");
    reports.closed().expect("native close ownership");
}
