use dope_quic::{
    config::keys::Identity,
    conn::life::options::{Options, Path, Security},
    proto::cid,
    runtime::endpoint::config::Config,
};
use sark_core::{manifold::lane::limits::Bound, route::fault::Full};
use sark_h3::conn::options::{Error, Resource};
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
    assert_eq!(options.params().identity().cid_limit(), Path::CID_LIMIT);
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
fn funds_first_reply() {
    let offer = |config| {
        startup::Setup::try_new(config)
            .expect("H3 limits")
            .transport(NonZero::<usize>::MIN, Security::default())
            .map(|(options, _)| options.params().flow().bidi_count())
    };
    let mut app = server::Config::default();
    assert_eq!(offer(app.clone()).expect("mixed routes"), 480);
    app.protocol.egress.write_capacity = 2;
    assert!(matches!(
        offer(app.clone()),
        Err(startup::TransportError::Writes(Full {
            used: 0,
            added: 2,
            limit: 1
        }))
    ));
    app.writes = server::Writes::Headers;
    assert_eq!(offer(app).expect("HEAD only"), 1);
}

#[test]
fn rejects_fixed_layout() {
    let Ok(overflow) = usize::try_from(u64::from(u32::MAX) + 1) else {
        return;
    };
    let mut app = server::Config {
        max_connection_body_chunks: overflow,
        ..server::Config::default()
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
        app.clone(),
    );

    assert!(
        matches!(result, Err(startup::PrepareError::Application(ConfigError::Chunks(error))) if error.requested() == overflow)
    );

    app.protocol.streams.capacity = u32::MAX as usize;
    assert!(matches!(
        startup::Setup::try_new(app.clone()),
        Err(ConfigError::Protocol(Error::Limit(Bound::Map {
            resource: Resource::Stream,
            error,
        }))) if error.requested() == u32::MAX as usize
    ));
    app.protocol.streams.capacity = (1 << 30) - 2;
    assert!(matches!(
        startup::Setup::try_new(app.clone()),
        Err(ConfigError::Protocol(Error::Limit(Bound::Map {
            resource: Resource::ReadyStream,
            error,
        }))) if error.requested() == (1 << 30) + 1
    ));
    app.max_connection_body_chunks = 1;
    app.protocol.streams.capacity = (1 << 30) - 3;
    startup::Setup::try_new(app).expect("three critical streams fit exactly");
}
