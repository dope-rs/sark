pub mod common;

use std::{hint, num::NonZero};

use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready::task::owner;
use dope::core::driver::{Binding, settings};
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::wire;
use dope::manifold::network::wire::Identity;
use dope_test::alloc::Tracker;
use o3::buffer::hold::limits::Bound;
use sark_core::decode::Decode;
use sark_core::manifold::stream::Boundary;
use sark_fiber::{Config, EmptyState};
use sark_h1::server::{date, deadline::policies};
use sark_h2::{
    ClientRole, ServerRole,
    conn::{config, event::Event, machine::Connection},
    frame::{Block, layout::Headers},
    hpack::encode::Encoder,
    stream::Id,
};
use sark_http::field::metadata::block;

use crate::common::{
    h1::{DUPLEX_STATE, SingleDuplexApplication},
    h2::server::{CONNECT, EXTENDED},
    route::glue::agnostic::{self, AgnApp},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn duplex_bind_no_gzip() {
    dope_test::run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |(), _, core| {
            let driver = core.driver();
            let clock = date::Clock::new().expect("HTTP date clock");
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let config = Config::new(1).with_budget(Budget::new(Bound::new(4096), 0));
            let (bound, allocs) = Tracker::count(|| {
                SingleDuplexApplication::try_new::<_, 1, Identity, KeyTag<0>, _>(
                    &DUPLEX_STATE,
                    config,
                    binding,
                    policies::HeadOnly,
                    &clock,
                )
            });
            let bound = bound.expect("duplex application binding");
            assert_eq!(allocs, 0);
            hint::black_box(&bound);
        },
    );
}

#[test]
fn routes_without_alloc() {
    dope_test::run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |(), _, core| {
            let driver = core.driver();
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let app = AgnApp::try_h2::<wire::Identity, KeyTag<0>>(
                EmptyState::REF,
                Config::new(1),
                binding,
            )
            .expect("generated runtime must bind");
            let bad = [
                agnostic::FIELDS.as_slice(),
                agnostic::BAD_ENCODING.as_slice(),
            ]
            .concat();
            for (fields, invalid) in [(agnostic::FIELDS.as_slice(), false), (bad.as_slice(), true)]
            {
                let mut encoder = Encoder::try_new(4096).expect("encoder");
                let mut block = Vec::new();
                encoder
                    .try_encode(fields.iter().copied(), &mut block)
                    .expect("fields");
                let mut wire = Vec::new();
                Headers::new(Id::FIRST_CLIENT, Boundary::More, Block::End, None, &block)
                    .expect("HEADERS")
                    .encode(&mut wire)
                    .expect("frame");
                let client = Connection::<ClientRole>::try_new().expect("client");
                let mut server = Connection::<ServerRole>::try_new().expect("server");
                server
                    .ingress()
                    .ingest(client.output().first())
                    .expect("native preface");
                server.ingress().ingest(&wire).expect("native headers");
                let head = std::iter::from_fn(|| server.ingress().poll_event())
                    .find_map(|event| match event {
                        Event::Head { head, .. } => Some(head),
                        _ => None,
                    })
                    .expect("admitted native head");
                let (prepared, (count, bytes)) = Tracker::usage(|| app.try_full(head));
                if invalid {
                    assert!(matches!(
                        prepared,
                        Err(sark_core::decode::HeadError::Schema(
                            agnostic::AgnAppHeadCause::R0001(sark_core::route::Error::Header {
                                field: agnostic::PairReqIdentity::Header0,
                                cause: sark_core::request::field::Error::AcceptEncoding(
                                    sark_http::field::head::Error::Value
                                ),
                            })
                        ))
                    ));
                } else {
                    prepared.expect("route head must be valid");
                    assert_eq!((count, bytes), (0, 0));
                }
            }
        },
    );
}

#[test]
fn full_connect_forms() {
    dope_test::run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |(), _, core| {
            let driver = core.driver();
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let app = SingleDuplexApplication::try_h2::<_, 1, Identity, KeyTag<0>>(
                &DUPLEX_STATE,
                Config::new(1),
                binding,
            )
            .expect("generated runtime must bind");
            for fields in [CONNECT.as_slice(), EXTENDED.as_slice()] {
                let mut encoder = Encoder::try_new(4096).expect("encoder");
                let mut block = Vec::new();
                encoder
                    .try_encode(fields.iter().map(|field| field.as_record()), &mut block)
                    .expect("fields");
                let mut wire = Vec::new();
                Headers::new(Id::FIRST_CLIENT, Boundary::More, Block::End, None, &block)
                    .expect("HEADERS")
                    .encode(&mut wire)
                    .expect("frame");
                let client = Connection::<ClientRole>::try_new().expect("client");
                let mut server = Connection::<ServerRole>::with_config(config::Config {
                    local_settings: config::Settings {
                        enable_connect_protocol: block::Connect::Enabled,
                        ..config::Settings::DEFAULT
                    },
                    ..config::Config::default()
                })
                .expect("server");
                server
                    .ingress()
                    .ingest(client.output().first())
                    .expect("native preface");
                server.ingress().ingest(&wire).expect("native headers");
                let head = std::iter::from_fn(|| server.ingress().poll_event())
                    .find_map(|event| match event {
                        Event::Head { head, .. } => Some(head),
                        _ => None,
                    })
                    .expect("admitted native CONNECT head");
                assert!(
                    app.try_full(head).is_ok(),
                    "classic and extended CONNECT routes"
                );
            }
        },
    );
}

#[test]
fn full_asterisk() {
    dope_test::run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |(), _, core| {
            let driver = core.driver();
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let app =
                AgnApp::try_h2::<Identity, KeyTag<0>>(EmptyState::REF, Config::new(1), binding)
                    .expect("generated runtime must bind");
            let mut encoder = Encoder::try_new(4096).expect("encoder");
            let mut block = Vec::new();
            encoder
                .try_encode(agnostic::ASTERISK.iter().copied(), &mut block)
                .expect("fields");
            let mut wire = Vec::new();
            Headers::new(Id::FIRST_CLIENT, Boundary::More, Block::End, None, &block)
                .expect("HEADERS")
                .encode(&mut wire)
                .expect("frame");
            let client = Connection::<ClientRole>::try_new().expect("client");
            let mut server = Connection::<ServerRole>::try_new().expect("server");
            server
                .ingress()
                .ingest(client.output().first())
                .expect("native preface");
            server.ingress().ingest(&wire).expect("native headers");
            let head = std::iter::from_fn(|| server.ingress().poll_event())
                .find_map(|event| match event {
                    Event::Head { head, .. } => Some(head),
                    _ => None,
                })
                .expect("admitted native OPTIONS head");
            assert!(app.try_full(head).is_ok(), "full OPTIONS route");
        },
    );
}
