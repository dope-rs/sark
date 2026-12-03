pub mod common;

use std::{cell::Cell, hint, num};

use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::driver::schedule::ready::task::owner;
use dope::core::driver::settings;
use dope::manifold::network::wire;
use dope::core::executor::task::storage::scope::Brand;
use dope_test::alloc::Tracker;
use o3::alloc;
use sark_fiber::Config;
use sark_h1::server::{date, deadline::policies, listener::bind};

use crate::common::{
    h1::retained::State,
    route::glue::storage::{GlobalBudgetApp, MixedStorageApp},
};
use common::route::with_scope;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn direct_plan_is_lazy() {
    let failures = Cell::new(Vec::new());
    let state = State(&failures);
    let h1_cfg = Config::new(4);

    let ((), (h1_alloc, h1_bytes)) = Tracker::usage(|| {
        Brand::with(|brand| {
            hint::black_box(MixedStorageApp::new::<wire::Identity, KeyTag<0>>(
                brand, &state, h1_cfg,
            ));
        });
    });
    assert_eq!(
        h1_alloc, 0,
        "the direct application records a static plan and defers its plane to listener bind",
    );
    assert_eq!(h1_bytes, 0, "the direct plan retains no allocated bytes");
}

#[test]
fn listener_prepares() {
    let failures = Cell::new(Vec::new());
    let state = State(&failures);
    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
            let clock = date::Clock::new().expect("HTTP date clock");
            let owners = owner::Capacity::new(num::NonZero::<u32>::MIN);
            Brand::with(|brand| {
                let binding = driver::Binding::new(driver.driver_ref().timer(), owners);
                let app = GlobalBudgetApp::new::<wire::Identity, KeyTag<0>>(
                    brand,
                    &state,
                    Config::new(1),
                );
                let (result, activity) = Tracker::activity(|| {
                    Tracker::fail_after(0, || {
                        bind::Bind::try_bind(app, binding, policies::HeadOnly, &clock)
                    })
                });
                assert!(matches!(
                    result,
                    Err(bind::Error::Allocation(alloc::Error::Exhausted))
                ));
                assert_eq!(activity.allocations, 0);
                assert_eq!(activity.deallocations, 0);
                assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
            });
            Brand::with(|brand| {
                let binding = driver::Binding::new(driver.driver_ref().timer(), owners);
                let app = GlobalBudgetApp::new::<wire::Identity, KeyTag<0>>(
                    brand,
                    &state,
                    Config::new(1),
                );
                let (runtime, allocs) = Tracker::count(|| {
                    bind::Bind::try_bind(app, binding, policies::HeadOnly, &clock)
                });
                let runtime = runtime.expect("direct task storage binding");
                assert_eq!(allocs, 1);
                hint::black_box(&runtime);
            });
        },
    );
}

#[test]
fn driver_prepares_storage() {
    let failures = Cell::new(Vec::new());
    let state = State(&failures);

    with_scope(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        |scope| {
            let driver = scope.context();
            Brand::with(|brand| {
                let owners = owner::Capacity::new(num::NonZero::<u32>::MIN.saturating_add(3));
                let binding = driver::Binding::new(driver.driver_ref().timer(), owners);
                let (runtime, (allocs, bytes)) = Tracker::usage(|| {
                    MixedStorageApp::try_h2::<wire::Identity, KeyTag<0>>(
                        brand, &state, Config::new(4), binding,
                    )
                });
                let runtime = runtime.expect("route task storage must fit the driver binding");

                assert_ne!(
                    allocs, 0,
                    "driver bind must prepare the fixed route pools and owner scheduler",
                );
                assert_ne!(
                    bytes, 0,
                    "prepared route pools must own their backing bytes"
                );
                hint::black_box(&runtime);
            })
        },
    );
}
