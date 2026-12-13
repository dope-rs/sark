pub mod common;

use std::{cell::Cell, convert::Infallible, hint, num::NonZero, time::Duration};

use dope::core::{
    driver::{
        Binding,
        route::{KeyTag, table::conn},
        schedule::ready::node::owner,
        settings::{self, claim::Needs},
    },
    executor::session::OBSERVE,
    io::socket,
};
use dope::manifold::{
    app::receive::limits::Budget,
    network::{
        listener::{self, config::Prepared, native::Fixed},
        wire::Identity,
    },
    timing,
};
use dope::runtime::random::HashState;
use dope_test::{
    alloc::Tracker,
    harness::{Executor, server::Pair},
};
use o3::{alloc, base::cell::region::Seed, buffer::hold::limits::Bound};
use sark_core::{life::mode::Disabled, manifold::stream::Boundary};
use sark_fiber::{Config, EmptyState, Throughput, server::Serve};
use sark_h1::server::{deadline::policies, listener::bind};
use sark_h2::server::runtime;
use sark_http::field::date;

use crate::common::{
    h1::{DUPLEX_STATE, SingleDuplexApplication, retained::State},
    h2::{peer::Peer, server::CONFIG},
    route::glue::{
        agnostic::{self, AgnApp},
        storage::{GlobalBudgetApp, MixedStorageApp},
    },
    server::Plan,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn direct_plan_is_lazy() {
    let listener = Plan::new(([127, 0, 0, 1], 0).into(), Duration::from_secs(1)).build();
    let (_, activity) = Tracker::activity(|| hint::black_box(MixedStorageApp::plan(listener)));
    assert_eq!(activity, Default::default());
}

#[test]
fn listener_prepares() {
    let failures = Cell::new(Vec::new());
    let state = State(&failures);
    Executor((), settings::Config::for_profile::<Throughput>())
        .try_clean(|core, _: &mut (), _| {
            let clock = date::Clock::new().expect("HTTP date clock");
            let owners = owner::Capacity::new(NonZero::<u32>::MIN);
            let binding = Binding::new(core.driver_ref().timer(), owners);
            let config = Config::new(1).with_budget(Budget::new(Bound::new(4096), 0));
            let (bound, allocs) = Tracker::count(|| {
                SingleDuplexApplication::<KeyTag<0>, 1>::try_new::<Identity, KeyTag<0>, Fixed, _, _>(
                    &DUPLEX_STATE,
                    config,
                    Disabled(()),
                    binding,
                    policies::HeadOnly,
                    &clock,
                )
            });
            hint::black_box(&bound.expect("duplex application binding"));
            assert_eq!(allocs, 0);

            for fail in [true, false] {
                Seed::scope(&mut (), |seed, ()| {
                    let brand = seed.token();
                    let binding = Binding::new(core.driver_ref().timer(), owners);
                    let build = || {
                        GlobalBudgetApp::try_new::<Identity, KeyTag<0>, Fixed, _, _>(
                            brand,
                            &state,
                            Config::new(1),
                            Disabled(()),
                            binding,
                            policies::HeadOnly,
                            &clock,
                        )
                    };
                    if fail {
                        let (result, activity) =
                            Tracker::activity(|| Tracker::fail_after(0, build));
                        assert!(matches!(
                            result,
                            Err(bind::Error::Allocation(alloc::Error::Exhausted))
                        ));
                        assert_eq!(activity, Default::default());
                    } else {
                        let (result, allocs) = Tracker::count(build);
                        let runtime = result.expect("direct task storage");
                        assert_eq!(allocs, 1);
                        hint::black_box(&runtime);
                    }
                });
            }
        })
        .expect("driver lifecycle");
}

#[test]
fn native_routes() {
    Pair::bind()
        .expect("H2 listener")
        .run(
            |source, listener| {
                let plan = runtime::Plan::<KeyTag<0>>::new(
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
                let mut reports = Plan::reports(layout);
                let (drive, shutdown) = Executor(source, layout)
                    .try_run(&mut reports, |core, domains, root| {
                        let mut watch = listener::Watch::new();
                        let driver = core.driver();
                        let hash = HashState::new(driver, listener::Domain::for_listener(0));
                        let (pending, prepared) = plan
                            .tasks(1)
                            .prepare_in(
                                Identity,
                                hash,
                                driver,
                                root.split().1.split().1.rank::<0>(),
                            )
                            .expect("H2 storage");
                        let app = AgnApp::try_h2(
                            EmptyState::REF,
                            Config::new(1),
                            pending,
                            prepared.binding(driver.driver_ref()),
                        )
                        .expect("H2 application");
                        let result = {
                            let (watch, wait) = watch.split();
                            let listener = prepared
                                .build(app, watch, driver, domains)
                                .expect("H2 listener");
                            OBSERVE.run(core, listener, Duration::from_secs(2), |app| {
                                app.drive_until((), wait)
                                    .map(|exit| exit.map_continue(|_| ()))
                            })
                        };
                        watch.finish(result)
                    })
                    .expect("native lifecycle")
                    .expect("H2 session");
                assert!(shutdown.is_none(), "{shutdown:?}");
                drive.expect("H2 execution");
                assert!(reports.into_events().expect("H2 reclamation").is_empty());
                Ok::<(), Infallible>(())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("H2 settings");
                let mut reversed = agnostic::FIELDS;
                reversed.swap(0, 2);
                let named = (b"418".as_slice(), Some(b"named-pair".as_slice()));
                for (fields, extra, (code, body)) in [
                    (agnostic::FIELDS.as_slice(), [].as_slice(), named),
                    (reversed.as_slice(), &[], named),
                    (
                        agnostic::FIELDS.as_slice(),
                        agnostic::BAD_ENCODING.as_slice(),
                        (b"400".as_slice(), None),
                    ),
                    (
                        agnostic::ASTERISK.as_slice(),
                        [].as_slice(),
                        (b"200".as_slice(), Some(b"ok".as_slice())),
                    ),
                ] {
                    let stream = peer
                        .client
                        .egress()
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
