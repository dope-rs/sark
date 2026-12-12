pub mod common;

use dope::manifold::network::listener::native::Fixed;
use std::{cell::Cell, hint, num::NonZero, time::Duration};

use dope::core::driver::{Binding, route::KeyTag, schedule::ready::task::owner, settings};
use dope::manifold::network::wire;
use dope_test::{alloc::Tracker, harness::Executor};
use o3::{alloc, base::cell::region::Token};
use sark_core::life::mode::Disabled;
use sark_fiber::{Config, Throughput, server::Serve};
use sark_h1::server::{deadline::policies, listener::bind};
use sark_http::field::date;

use common::{
    h1::retained::State,
    route::glue::storage::{GlobalBudgetApp, MixedStorageApp},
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
            for fail in [true, false] {
                Token::scope(|brand| {
                    let binding = Binding::new(core.driver_ref().timer(), owners);
                    let build = || {
                        GlobalBudgetApp::try_new::<wire::Identity, KeyTag<0>, Fixed, _, _>(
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
