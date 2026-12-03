use dope::core::executor::{Build as _, session::Session};
use dope_test::reclaim::Events;
pub mod common;

use std::{convert::Infallible, hint, num::NonZero, time::Duration};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind, table::conn};
use dope::core::driver::schedule::ready::task::owner;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::{Binding, settings};
use dope::core::io::socket;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::{
    listener::{self, config::Prepared},
    wire::Identity,
};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::{alloc::Tracker, harness::server::Pair, reclaim::Reports};
use o3::buffer::hold::limits::Bound;
use sark_core::{life::mode, manifold::stream::Boundary};
use sark_fiber::{Config, EmptyState};
use sark_h1::server::{date, deadline::policies};
use sark_h2::server::{runtime::Plan, task::timers};
use sark_http::field::{self, Entry, Lower, Pseudo, Value};

use crate::common::{
    h1::{DUPLEX_STATE, SingleDuplexApplication},
    h2::{peer::Peer, server::CONFIG},
    route::glue::agnostic::{self, AgnApp},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn duplex_bind_no_gzip() {
    let mut retired = Events::default();
    ().run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        (),
        (),
        &mut retired,
        |(), _, core| {
            let driver = core.driver();
            let clock = date::Clock::new().expect("HTTP date clock");
            let binding = Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let config = Config::new(1).with_budget(Budget::new(Bound::new(4096), 0));
            let (bound, allocs) = Tracker::count(|| {
                SingleDuplexApplication::<KeyTag<0>, 1>::try_new::<Identity, KeyTag<0>, _, _>(
                    &DUPLEX_STATE,
                    config,
                    mode::Disabled,
                    binding,
                    policies::HeadOnly,
                    &clock,
                )
            });
            let bound = bound.expect("duplex application binding");
            assert_eq!(allocs, 0);
            hint::black_box(&bound);
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        retired.0.is_empty(),
        "unexpected retired operations: {:?}",
        retired.0
    );
}

#[test]
fn native_routes() {
    Pair::bind()
        .expect("H2 listener")
        .run(
            |source, listener| {
                let plan = Plan::<KeyTag<0>>::new(
                    Prepared {
                        bind: listener.local_addr(),
                        connections: conn::Capacity::fixed::<1>(),
                        per_ip: None,
                        direct_flights: Default::default(),
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                    },
                    settings::Receive::fixed::<64, { 32 << 10 }>(),
                    CONFIG,
                )
                .expect("H2 plan")
                .with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.exact::<timing::Throughput>())
                    .expect("H2 resources");
                let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                {
                    let result = source.run(
                        layout,
                        (),
                        (),
                        &mut reports,
                        |(), _, core| {
                            let mut watch = listener::Watch::new();
                            let hash =
                                HashState::new(&core.driver(), listener::Domain::for_listener(0));
                            let prepared = plan
                                .tasks(1)
                                .prepare_in::<Identity, _, _, _, _>(
                                    Identity,
                                    hash,
                                    &mut core.driver(),
                                )
                                .expect("H2 storage")
                                .try_config(timers::Disabled, ())
                                .expect("H2 protocol");
                            let app = AgnApp::try_h2::<Identity, KeyTag<0>>(
                                EmptyState::REF,
                                Config::new(1),
                                prepared.binding(core.driver().driver_ref()),
                            )
                            .expect("H2 application");
                            let result = {
                                let (watch, wait) = watch.split();
                                let listener = prepared
                                    .build(app, watch, &mut core.driver())
                                    .expect("H2 listener");
                                Session::run_for(core, listener, Duration::from_secs(2), |app| {
                                    app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                                })
                            };
                            watch.finish(result)
                        },
                        |native| native.expect("native lifecycle"),
                    );
                    result
                        .as_ref()
                        .expect("H2 session")
                        .as_ref()
                        .expect("H2 execution");
                }
                assert!(reports.into_events().expect("H2 reclamation").is_empty());
                Ok::<(), Infallible>(())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("H2 settings");
                let named = [
                    Entry::pseudo(
                        Pseudo::Method,
                        field::literal!(Value::try_bytes(agnostic::FIELDS[0].value)),
                    ),
                    Entry::pseudo(
                        Pseudo::Scheme,
                        field::literal!(Value::try_bytes(agnostic::FIELDS[1].value)),
                    ),
                    Entry::pseudo(
                        Pseudo::Path,
                        field::literal!(Value::try_bytes(agnostic::FIELDS[2].value)),
                    ),
                ];
                let options = [
                    Entry::pseudo(
                        Pseudo::Method,
                        field::literal!(Value::try_bytes(agnostic::ASTERISK[0].value)),
                    ),
                    Entry::pseudo(
                        Pseudo::Scheme,
                        field::literal!(Value::try_bytes(agnostic::ASTERISK[1].value)),
                    ),
                    Entry::pseudo(
                        Pseudo::Authority,
                        field::literal!(Value::try_bytes(agnostic::ASTERISK[2].value)),
                    ),
                    Entry::pseudo(
                        Pseudo::Path,
                        field::literal!(Value::try_bytes(agnostic::ASTERISK[3].value)),
                    ),
                ];
                let bad = agnostic::BAD_ENCODING.map(|entry| {
                    Entry::new(
                        Lower::try_bytes(entry.name).expect("field name"),
                        Value::try_bytes(entry.value).expect("field value"),
                    )
                });
                for (fields, extra, code, body) in [
                    (
                        named.as_slice(),
                        [].as_slice(),
                        b"418".as_slice(),
                        Some(b"named-pair".as_slice()),
                    ),
                    (named.as_slice(), bad.as_slice(), b"400".as_slice(), None),
                    (
                        options.as_slice(),
                        [].as_slice(),
                        b"200".as_slice(),
                        Some(b"ok".as_slice()),
                    ),
                ] {
                    let stream = peer
                        .client
                        .streams()
                        .headers()
                        .request((fields, extra), Boundary::End)
                        .expect("H2 request");
                    peer.try_flush().expect("H2 request publication");
                    let (fields, actual) = peer.try_response(stream).expect("H2 response");
                    assert_eq!(
                        fields
                            .iter()
                            .find(|entry| entry.name == b":status")
                            .map(|entry| entry.value.as_slice()),
                        Some(code),
                    );
                    if let Some(body) = body {
                        assert_eq!(actual, body);
                    }
                }
            },
        )
        .expect("generated H2 routes");
}
