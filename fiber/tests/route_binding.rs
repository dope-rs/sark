pub mod common;

use std::{hint, num::NonZero};

use dope::core::driver::{Binding, settings};
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready::task::owner;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::wire;
use dope::manifold::network::wire::Identity;
use dope_test::alloc::Tracker;
use o3::buffer::hold::limits::Bound;
use sark_core::decode::Decode;
use sark_fiber::{Config, EmptyState};
use sark_h1::server::{date, deadline::policies};
use sark_http::field::metadata::block;

use crate::common::{
    h1::{DUPLEX_STATE, SingleDuplexApplication},
    h2::server::{CONNECT, EXTENDED},
    route::{
        glue::agnostic::{self, AgnApp},
        metadata::{DecodeExt as _, EntriesExt as _},
    },
};
use common::route::with_scope;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn duplex_bind_no_gzip() {
    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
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
    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let app = AgnApp::try_h2::<wire::Identity, KeyTag<0>>(
                EmptyState::REF, Config::new(1), binding,
            )
            .expect("generated runtime must bind");

            let full = agnostic::FIELDS
                .try_raw(block::Connect::Disabled)
                .expect("router metadata fixture")
                .try_request()
                .ok()
                .expect("admitted request");
            let (prepared, (count, bytes)) = Tracker::usage(|| app.try_full(full));
            prepared.expect("route head must be valid");
            assert_eq!((count, bytes), (0, 0));

            let fields = agnostic::FIELDS
                .try_decoded()
                .expect("router metadata fixture");
            let planned = app
                .try_select(fields)
                .expect("retained metadata")
                .try_request()
                .ok()
                .expect("admitted request");
            let (prepared, (count, bytes)) = Tracker::usage(|| app.try_head(planned));
            prepared.expect("route head must be valid");
            assert_eq!((count, bytes), (0, 0));

            let fields = [
                agnostic::FIELDS.as_slice(),
                agnostic::BAD_ENCODING.as_slice(),
            ]
            .concat();
            let full = fields
                .try_raw(block::Connect::Disabled)
                .expect("native field admission")
                .try_request()
                .ok()
                .expect("request");
            let planned = app
                .try_select(fields.try_decoded().expect("decoded fields"))
                .expect("selected fields")
                .try_request()
                .ok()
                .expect("request");
            for result in [app.try_full(full), app.try_head(planned)] {
                assert!(matches!(
                    result,
                    Err(sark_core::decode::HeadError::Schema(
                        agnostic::AgnAppHeadCause::R0001(sark_core::route::Error::Header {
                            field: agnostic::PairReqIdentity::Header0,
                            cause: sark_core::request::field::Error::AcceptEncoding(
                                sark_http::field::head::Error::Value
                            ),
                        })
                    ))
                ));
            }
        },
    );
}

#[test]
fn full_connect_forms() {
    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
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
            let classic = CONNECT.map(|entry| entry.as_record());
            let extended = EXTENDED.map(|entry| entry.as_record());
            let full = [classic.as_slice(), extended.as_slice()].map(|fields| {
                let head = fields
                    .try_raw(block::Connect::Enabled)
                    .expect("CONNECT metadata")
                    .try_request()
                    .ok()
                    .expect("admitted CONNECT request");
                app.try_full(head).is_ok()
            });
            assert_eq!(
                full,
                [true, true],
                "classic and extended CONNECT full routes"
            );
        },
    );
}

#[test]
fn full_asterisk() {
    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let app = AgnApp::try_h2::<Identity, KeyTag<0>>(
                EmptyState::REF, Config::new(1), binding,
            )
            .expect("generated runtime must bind");
            let head = agnostic::ASTERISK
                .try_raw(block::Connect::Disabled)
                .expect("OPTIONS metadata")
                .try_request()
                .ok()
                .expect("admitted OPTIONS request");
            assert!(app.try_full(head).is_ok(), "full OPTIONS route");
        },
    );
}
