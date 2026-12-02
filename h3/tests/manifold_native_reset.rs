pub mod common;

use common::conn::{
    bridge::Pair,
    native::{Native, Receiver},
};
use dope::{
    core::{
        driver::{
            life::{creation::Attempt, domain},
            settings::{self, claim::Needs},
        },
        executor::{Build, session},
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    config,
    conn::life::tls::clients::Authority,
    proto::cid,
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use sark_h3::manifold::Session;
use sark_http::field::metadata::block;
use std::net::SocketAddr;

#[test]
fn first_terminal_survives_native_callback() {
    let identity = config::raw::Identity::from_seed(&[0x71; 32]).expect("identity");
    let bind = SocketAddr::from(([127, 0, 0, 1], 0));
    let auth = Authority::try_new(
        config::raw::Identity::client(identity.public_key()).expect("client TLS"),
        bind.ip().into(),
    )
    .expect("client authority");
    let config = Config {
        max_conns: 1,
        outgoing_capacity: 8,
        outgoing_bytes_capacity: 16_384,
        packet_buffer_slots: 8,
        packet_buffer_bytes: 2048,
        cid_rotation: cid::Rotation::disabled(),
        opening_lifetime: None,
    };
    let options = Pair::try_config().expect("QUIC options");
    let params = options.params().clone();
    let client = client::Plan::<1, receive::Retained>::new(bind, config).expect("client plan");
    let server = server::Plan::<2>::new(
        bind,
        identity.server().expect("server TLS"),
        options,
        config,
    )
    .expect("server plan");
    let claims = (client.as_ref(), server.as_ref());
    let config = Needs::from_tree(&claims)
        .expect("claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(128_u32).expect("receive buffers"),
            Len::try_from(2048).expect("packet size"),
        )))
        .expect("driver config");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut create = Attempt::new();
    let admitted = source.try_build(&mut create, config);
    let generation = match admitted {
        Ok(generation) => Ok(generation),
        Err(ref error) => Err(error.kind()),
    }
    .expect("driver admission");
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |_, _, core| {
                let (server, client) = {
                    let driver = core.driver();
                    let server = server
                        .bind(
                            Receiver::new(Session::<_, block::Plan>::new().expect("server H3")),
                            driver,
                        )
                        .expect("server bind");
                    let client = client
                        .bind(Receiver::new(Session::new().expect("client H3")), driver)
                        .expect("client bind");
                    (server, client)
                };
                let peer = server.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(
                    &mut completion,
                    Native {
                        client,
                        server,
                        connect: Some((peer, auth, params)),
                        phase: 0,
                        original: None,
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run_for(TIMEOUT);
                        assert_eq!(
                            app.inspect().get_ref().phase,
                            4,
                            "native terminals delivered and retired"
                        );
                        result.map(|_| ())
                    },
                )
                .expect("session completion")
                .expect("application completion");
            },
            &mut (),
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
}
