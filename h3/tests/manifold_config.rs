use dope_quic::{
    config::keys::Identity,
    conn::life::options::{Options, Security},
    proto::cid,
    runtime::endpoint::config::Config,
};
use sark_h3::manifold::server::{self, ConfigError, startup};
use std::num::NonZero;

#[test]
fn bounds_transport() {
    let mut config = server::Config {
        max_request_body_bytes: 0,
        max_connection_body_bytes: 0,
        ..server::Config::default()
    };
    config.protocol.streams.capacity = 1;
    config.protocol.protocol.max_frame_bytes = 2048;
    config.protocol.ingress.retained_bytes = 8192;
    let setup = startup::Setup::try_new(config.clone()).expect("H3 limits");
    let (options, endpoint) = setup
        .transport(NonZero::<usize>::MIN, Security::default())
        .expect("transport");
    let flow = options.params().flow();
    assert_eq!((flow.bidi_count(), flow.uni_count()), (1, 3));
    assert_eq!(flow.initial_data().get(), 8192);
    assert_eq!(
        (flow.local_bidi().get(), flow.remote_bidi().get()),
        (0, 2064)
    );
    assert_eq!(flow.stream_uni().get(), 2064);
    assert_eq!(endpoint.max_conns, 1);
    config.protocol.ingress.retained_bytes = 2063;
    let setup = startup::Setup::try_new(config).expect("H3 limits");
    assert!(matches!(
        setup.transport(NonZero::<usize>::MIN, Security::default()),
        Err(startup::TransportError::Window {
            frame: 2048,
            bytes: 2063
        })
    ));
}

#[test]
fn rejects_fixed_layout() {
    let Ok(overflow) = usize::try_from(u64::from(u32::MAX) + 1) else {
        return;
    };
    let result = startup::Plan::<0>::try_new(
        "127.0.0.1:0".parse().expect("loopback bind address"),
        Identity::from_seed(&[0x6a; 32])
            .expect("fixture signing key")
            .server()
            .expect("fixture TLS config"),
        Options::default(),
        Config {
            max_conns: 1,
            outgoing_capacity: 1,
            outgoing_bytes_capacity: 1200,
            packet_buffer_slots: 1,
            packet_buffer_bytes: 1200,
            cid_rotation: cid::Rotation::disabled(),
            opening_lifetime: None,
        },
        server::Config {
            max_connection_body_chunks: overflow,
            ..server::Config::default()
        },
    );

    assert!(
        matches!(result, Err(startup::PrepareError::Application(ConfigError::Chunks(error))) if error.requested() == overflow)
    );
}
