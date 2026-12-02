pub mod common;

use o3::buffer::resident::bound;

use std::{
    cell::Cell,
    io::{Read, Write},
    net::Ipv4Addr,
    ops::ControlFlow,
    sync::Arc,
};

use common::{
    body::headers,
    tls::{self, Output as _},
};
use dope::core::driver::life::creation::Attempt;
use dope::core::driver::life::domain::Teardown;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::{Build as _, session};
use dope::core::io::socket;
use dope::core::io::socket::option::Switch;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::listener;
use dope::manifold::network::listener::config;
use dope::manifold::network::wire::domain;
use dope::manifold::timing;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::{harness::server::Pair, reclaim::Reports};
use dope_tls::{
    config::raw::Identity,
    tls::{
        Tls,
        endpoint::{self, layout::Staged},
        roles,
    },
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    ClientRole,
    conn::{self, event::Event, machine::Connection},
    frame::{Ack, layout::Data, numbers::ErrorCode, payload::Ping},
    server::{
        self,
        runtime::{Plan, app},
        service,
    },
};

#[test]
fn retains_across_records() {
    for reject in [false, true] {
        Pair::bind()
            .expect("H2 TLS listener")
            .check(
                |context, listener| {
                    let done = Cell::new(0);
                    let reported = Cell::new(Ok(0));
                    let plan = Plan::<KeyTag<0>>::new(
                        config::Prepared {
                            bind: listener.local_addr(),
                            connections: Capacity::fixed::<1>(),
                            per_ip: None,
                            direct_flights: Default::default(),
                            backlog: socket::Backlog::fixed::<1>(),
                            stream: tcp::StreamConfig {
                                no_delay: Some(Switch::On),
                                ..Default::default()
                            },
                            transport: Default::default(),
                            egress: Default::default(),
                        },
                        settings::Receive::fixed::<128, 1024>(),
                        server::Config {
                            max_request_body_bytes: tls::BODY_LEN,
                            max_request_body_chunks: tls::RECORDS + 1,
                            max_connection_body_bytes: tls::BODY_LEN,
                            max_connection_body_chunks: tls::RECORDS + 1,
                            max_outbound_bytes: 4096,
                        },
                    )
                    .expect("H2 TLS setup")
                    .with_bound(listener);
                    let owner = domain::Owner::<_, KeyTag<0>>::try_new(plan.connections())
                        .expect("H2 TLS setup");
                    let wire = endpoint::Config::from(Arc::new(
                        Identity::from_seed(&tls::SEED)
                            .expect("TLS server identity")
                            .server()
                            .expect("TLS server config"),
                    ))
                    .with_staged(Staged::fixed::<64>());
                    let handler = tls::Retained(&done);
                    let fault = tls::Diagnostic(&reported);
                    let layout = Needs::from_tree(&plan)
                        .and_then(|needs| {
                            needs.apply_to(settings::Config::for_profile::<timing::Throughput>())
                        })
                        .expect("H2 TLS setup");
                    let mut reports =
                        Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                    let mut finish = session::Completion::new();
                    let mut attempt = Attempt::new();
                    let mut teardown = Teardown::default();
                    let generation = context
                        .try_build(&mut attempt, layout)
                        .unwrap_or_else(|cause| panic!("driver: {:?}", cause.kind()));
                    let outcome = generation.run(
                        &mut teardown,
                        (),
                        (),
                        |(), _, session| {
                            let wire = owner
                                .bind(wire)
                                .map_err(dope::core::BranchError::First)
                                .map_err(lending::Error::Build)?;
                            let (install, protocol) = plan.into_install(wire);
                            let app = app::App::<KeyTag<0>, _, Tls<roles::Server>, _>::try_sync(
                                service::Route::<_, bound::Unbounded>::new(handler),
                                protocol,
                                fault,
                            )
                            .map_err(manifold::BuildError::Factory)
                            .map_err(dope::core::BranchError::Second)
                            .map_err(lending::Error::Build)?;
                            let hash = HashState::new(
                                &session.driver(),
                                listener::Domain::for_listener(0),
                            );
                            let prepared = install
                                .prepare(hash, &mut session.driver())
                                .map_err(manifold::BuildError::Create)
                                .map_err(dope::core::BranchError::Second)
                                .map_err(lending::Error::Build)?;
                            let mut watch = listener::Watch::new();
                            let completed = {
                                let (watch, wait) = watch.split();
                                let native = prepared
                                    .build(app, watch, &mut session.driver())
                                    .map_err(manifold::BuildError::Create)
                                    .map_err(dope::core::BranchError::Second)
                                    .map_err(lending::Error::Build)?;
                                match session.admit((), None) {
                                    Ok(session) => {
                                        session.drive_until(manifold::app::Host::new(native), wait)
                                    }
                                    Err(failed) => failed,
                                }
                            };
                            watch.finish(completed.finish(&mut finish))
                        },
                        &mut reports,
                    );
                    match &outcome {
                        Ok(Ok(result)) => {
                            result.as_ref().expect("H2 TLS execution");
                        }
                        Ok(Err(lending::Error::Build(cause))) => {
                            panic!("H2 TLS construction: {cause:?}")
                        }
                        Ok(Err(lending::Error::Run(cause))) => {
                            panic!("H2 TLS session: {:?}", cause.cause())
                        }
                        Err(cause) => panic!("H2 TLS retirement: {:?}", cause.cause()),
                    }
                    drop(outcome);
                    assert!(
                        reports
                            .events()
                            .expect("H2 TLS reclaim ownership")
                            .is_empty(),
                        "unexpected H2 TLS retirement: {reports:?}"
                    );
                    assert_eq!(reported.get()?, usize::from(reject), "H2 TLS diagnostic");
                    Ok::<_, tls::Unexpected>(done.get())
                },
                |address| {
                    let key = Identity::from_seed(&tls::SEED)
                        .expect("TLS peer identity")
                        .public_key();
                    let mut wire = tls::Peer::connect(
                        address,
                        Arc::new(Identity::client(key).expect("TLS peer key")),
                        Ipv4Addr::LOCALHOST.into(),
                    )
                    .expect("TLS handshake");
                    let mut config = conn::config::Config::default();
                    config.local_settings.max_header_list_size = reject.then_some(1);
                    let mut client =
                        Connection::<ClientRole>::with_config(config).expect("H2 client");
                    let stream = client
                        .streams()
                        .headers()
                        .request(
                            headers(b"/retained", b"33280").expect("H2 request fields"),
                            Boundary::More,
                        )
                        .expect("H2 request stream");
                    client.flush(&mut wire).expect("H2 request headers");
                    let mut record = Vec::with_capacity(16384);
                    Data::new(stream, Boundary::More, &tls::CHUNK)
                        .expect("DATA record stream")
                        .encode(&mut record)
                        .expect("DATA record encoding");
                    let record = tls::padded(record).expect("DATA record padding");
                    for _ in 0..tls::RECORDS {
                        wire.write_all(&record).expect("one 16KiB TLS DATA record");
                        wire.flush().expect("flush TLS DATA record");
                    }
                    let mut ping = Vec::with_capacity(16384);
                    Ping {
                        ack: Ack::Required,
                        opaque: tls::PING,
                    }
                    .encode(&mut ping)
                    .expect("PING record encoding");
                    wire.write_all(&tls::padded(ping).expect("PING record padding"))
                        .expect("16KiB TLS control record");
                    wire.flush().expect("flush TLS control record");
                    let mut input = [0; 16384];
                    let mut acked = false;
                    while !acked {
                        let read = wire.read(&mut input).expect("TLS control response");
                        assert_ne!(read, 0, "TLS control response ended");
                        client
                            .ingress()
                            .ingest(&input[..read])
                            .expect("H2 control response");
                        while let Some(event) = client.ingress().poll_event() {
                            match event {
                                Event::Ping {
                                    ack: Ack::Complete,
                                    opaque,
                                } => {
                                    assert_eq!(opaque, tls::PING);
                                    acked = true;
                                }
                                event => assert!(
                                    matches!(
                                        event,
                                        Event::PrefaceComplete
                                            | Event::SettingsApplied
                                            | Event::SettingsAck
                                    ),
                                    "unexpected event before END_STREAM"
                                ),
                            }
                        }
                        client.flush(&mut wire).expect("H2 control acknowledgments");
                    }
                    assert_eq!(
                        client
                            .streams()
                            .try_send(stream, &[], Boundary::End)
                            .expect("H2 peer send"),
                        ControlFlow::Continue(0),
                    );
                    client
                        .flush(&mut wire)
                        .expect("separate TLS END_STREAM record");

                    let mut status = None;
                    let mut body = Vec::new();
                    let mut ended = false;
                    while !ended {
                        let read = wire.read(&mut input).expect("TLS response");
                        assert_ne!(read, 0, "TLS response ended");
                        client
                            .ingress()
                            .ingest(&input[..read])
                            .expect("H2 response");
                        while let Some(event) = client.ingress().poll_event() {
                            match event {
                                Event::Head {
                                    stream_id: id,
                                    head,
                                    boundary,
                                    ..
                                } => {
                                    assert_eq!(id, stream);
                                    assert!(status.is_none(), "one response head");
                                    status = head
                                        .fields()
                                        .iter()
                                        .find(|field| field.name == b":status")
                                        .map(|field| field.value.to_vec());
                                    ended |= matches!(boundary, Boundary::End);
                                }
                                Event::Data {
                                    stream_id: id,
                                    data,
                                    boundary,
                                } => {
                                    assert_eq!(id, stream);
                                    for bytes in data.chunks() {
                                        body.extend_from_slice(bytes);
                                    }
                                    ended |= matches!(boundary, Boundary::End);
                                }
                                Event::StreamReset {
                                    stream_id: id,
                                    error,
                                    ..
                                } => {
                                    assert!(reject, "unexpected response reset");
                                    assert_eq!(id, stream);
                                    assert_eq!(error, ErrorCode::EnhanceYourCalm);
                                    ended = true;
                                }
                                event => assert!(
                                    matches!(
                                        event,
                                        Event::PrefaceComplete
                                            | Event::SettingsApplied
                                            | Event::SettingsAck
                                    ),
                                    "unexpected response event"
                                ),
                            }
                        }
                        client
                            .flush(&mut wire)
                            .expect("H2 response acknowledgments");
                    }
                    if reject {
                        assert!(status.is_none());
                        assert!(body.is_empty());
                    } else {
                        assert_eq!(status.as_deref(), Some(b"200".as_slice()));
                        assert_eq!(body, tls::RESPONSE);
                    }
                    assert!(wire.close().expect("authenticated TLS close").is_empty());
                },
                |result| assert_eq!(result.expect("TLS server completion"), 1),
            )
            .expect("TLS retained H2 body runtime");
    }
}
