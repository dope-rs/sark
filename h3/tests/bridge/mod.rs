use crate::common::conn::{
    bridge::Pair,
    native::{Native, Receiver},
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
    conn::life::{options::Security, tls::clients::Authority},
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
    wire::stream::Direction,
};
use dope_test::harness::Executor;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Reports};
use sark_core::http::field::metadata::block;
use sark_h3::manifold::{self, server::startup};
use std::ops::ControlFlow;
use std::{net::SocketAddr, num::NonZero};

mod config;
mod consume;
mod credit;
mod local;
mod pressure;
mod reset;
mod wait;

fn assert_pair<const RESET: bool>(octet: u8) {
    let identity = Identity::from_seed(&[octet; 32]).expect("identity");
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
    let outbound = Pair::try_config().expect("client options");
    if !RESET {
        assert!(outbound.params().flow().uni_count() > 3);
    }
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
                        let mut phase = reset::Phase::Open;
                        let mut connect = Some((peer, auth, outbound));
                        let bound: clock::Bound<clock::Span> = TIMEOUT.into();
                        loop {
                            let mut turn = app.turn(bound)?;
                            let outcome = 'step: {
                                let Some((mut ends, step)) = turn.step() else {
                                    break 'step Ok(ControlFlow::Continue(()));
                                };
                                let now = step.now();
                                if let Some((peer, auth, options)) = connect.take() {
                                    ends.client
                                        .connect(now, peer, &auth, options, vec![octet; 8])
                                        .expect("native connect");
                                }
                                if RESET {
                                    assert!(!ends.client.handler().certificate_failed);
                                }
                                if let Some(error) = ends.client.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                if RESET {
                                    assert!(!ends.server.handler().generation_changed);
                                    assert!(!ends.server.handler().certificate_failed);
                                }
                                if let Some(error) = ends.server.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                if !ends.client.handler().ready || !ends.server.handler().ready {
                                    break 'step Ok(ControlFlow::Continue(()));
                                }
                                if RESET {
                                    break 'step Ok(phase.advance(ends, now));
                                }
                                let server = ends.server.sole().expect("native server");
                                ends.server.connections(now).run(server, |link| {
                                    let (_, mut quic) = link.expect("server scope");
                                    for role in ["control", "QPACK encoder", "QPACK decoder"] {
                                        assert!(
                                            quic.sender().open_handle(Direction::Uni).is_ok(),
                                            "{role} stream was refused"
                                        );
                                    }
                                    assert!(
                                        quic.sender().open_handle(Direction::Uni).is_err(),
                                        "a fourth local stream was admitted"
                                    );
                                });
                                Ok(ControlFlow::Break(()))
                            };
                            let _ = turn.finish()?;
                            match outcome {
                                Ok(ControlFlow::Break(())) => return Ok::<_, drive::Error>(Ok(())),
                                Ok(ControlFlow::Continue(())) => {}
                                Err(error) => return Ok(Err(error)),
                            }
                        }
                    })
                    .expect("session retirement")
                    .expect("native drive")
                    .expect(if RESET {
                        "native terminal sequence"
                    } else {
                        "local stream bound"
                    });
            },
        )
        .expect("driver retirement");
    reports.closed().expect("native close ownership");
}
