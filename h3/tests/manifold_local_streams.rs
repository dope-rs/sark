pub mod common;

use dope_test::harness::Executor;
use common::conn::{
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
use dope_test::{harness::scenario::TIMEOUT, reclaim::Reports};
use sark_h3::manifold::{self, server::startup};
use sark_http::field::metadata::block;
use std::{net::SocketAddr, num::NonZero};

#[test]
fn bounds_local_streams() {
    let identity = Identity::from_seed(&[0x73; 32]).expect("identity");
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
    assert!(params.flow().uni_count() > 3);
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
                        let mut opened = false;
                        let mut connect = Some((peer, auth, params));
                        let bound: clock::Bound<clock::Span> = TIMEOUT.into();
                        while !opened {
                            let mut turn = app.turn(bound)?;
                            let outcome = 'step: {
                                let Some((mut ends, step)) = turn.step() else {
                                    break 'step Ok(());
                                };
                                let now = step.now();
                                if let Some((peer, auth, params)) = connect.take() {
                                    ends.client
                                        .connect(now, peer, &auth, params, vec![0x73; 8])
                                        .expect("native connect");
                                }
                                if let Some(error) = ends.client.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                if let Some(error) = ends.server.handler().failure.take() {
                                    break 'step Err(error);
                                }
                                if !ends.client.handler().ready || !ends.server.handler().ready {
                                    break 'step Ok(());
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
                                opened = true;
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
                    .expect("local stream bound");
            },
        )
        .expect("driver retirement");
    reports.closed().expect("native close ownership");
}
