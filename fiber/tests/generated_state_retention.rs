pub mod common;

use std::{cell::Cell, convert::Infallible, marker::PhantomData, time::Duration};

use common::{
    route::glue::task::{self, generics},
    server::{self, peer::request_to_eof},
};
use dope::core::executor::session;
use dope::core::executor::task::storage::scope::Brand;
use dope::manifold::network::wire;
use dope::{
    core::driver::life::{creation::Attempt, domain::Teardown},
    core::executor::Build as _,
    manifold::{network::listener as native, timing::interval::Interval},
    runtime::random::HashState,
};
use dope_test::harness::server::Pair;
use sark_fiber::Config;

#[test]
fn retains_generic_body() {
    let harness = Pair::bind().expect("bind isolated listener");
    let plan = server::Plan::new(harness.addr(), Duration::from_secs(5)).build();
    harness
        .run(
            |context, listener| {
                let first = String::from("generic ");
                let second = String::from("response");
                let encoded = Cell::new(0);
                let state = generics::State::<_, 2> {
                    source: task::State {
                        first: first.as_bytes(),
                        second: second.as_bytes(),
                        encoded: &encoded,
                    },
                };
                let result = server::try_serve::<generics::App, _>(
                    plan,
                    context,
                    listener,
                    state,
                    server::MAX_CONNECTIONS,
                );
                assert_eq!(encoded.get(), 1);
                result
            },
            |address| {
                let response = request_to_eof(address, task::CASES[0].0, Duration::from_secs(3))
                    .expect("generic response");
                assert!(response.ends_with(b"generic response"));
            },
        )
        .expect("generic task harness");
}

#[test]
fn retains_scoped_body() {
    let harness = Pair::bind().expect("bind scoped listener");
    let plan = server::Plan::new(harness.addr(), Duration::from_secs(5)).build();
    harness
        .run(
            |context, listener| {
                let mut reports =
                    server::Plan::try_reports(&plan).expect("server descriptor claims");
                let (plan, clock, layout) = plan
                    .with_bound(listener)
                    .prepare()
                    .expect("server resources");
                let mut finish = session::Completion::new();
                let mut attempt = Attempt::new();
                let generation = context
                    .try_build(&mut attempt, layout)
                    .expect("driver creation");
                let mut teardown = Teardown::default();
                let result = generation.run(
                    &mut teardown,
                    (),
                    (),
                    |(), _, session| {
                        let first = String::from("scoped ");
                        let second = String::from("response");
                        let encoded = Cell::new(0);
                        let state = generics::Scoped::<_, 2> {
                            config: Cell::<&'static str>::new("independent"),
                            observed: Cell::new(None),
                            driver: PhantomData,
                            source: task::State {
                                first: first.as_bytes(),
                                second: second.as_bytes(),
                                encoded: &encoded,
                            },
                        };
                        Brand::with(|brand| {
                            let (install, deadline) = plan.into_install(wire::Identity);
                            let hash =
                                HashState::new(&session.driver(), native::Domain::for_listener(0));
                            let prepared = install
                                .prepare(hash, &mut session.driver())
                                .expect("listener preparation");
                            let binding = prepared.binding(session.driver().driver_ref());
                            let app = generics::ScopedApp::try_new(
                                brand,
                                &state,
                                Config::new(server::MAX_CONNECTIONS),
                                binding,
                                deadline,
                                &clock,
                            )
                            .expect("scoped app");
                            let mut watch = native::Watch::new();
                            let (watch_ref, wait) = watch.split();
                            let listener = prepared
                                .build(app, watch_ref, &mut session.driver())
                                .expect("listener build");
                            let date =
                                Interval::<dope::core::driver::route::KeyTag<1>>::every_second(
                                    &mut session.driver(),
                                )
                                .expect("Date interval");
                            let root = sark_h1::server::run::Root::new(listener, &clock, date);
                            let completed = match session.admit((), None) {
                                Ok(session) => {
                                    session.drive_until::<_, _, Infallible, _>(root, wait)
                                }
                                Err(failed) => failed,
                            };
                            watch
                                .finish(completed.finish(&mut finish))
                                .expect("session")
                                .expect("drive");
                        });
                        assert_eq!(encoded.get(), 1);
                        assert_eq!(state.observed.get(), Some("independent"));
                    },
                    &mut reports,
                );
                result
                    .as_ref()
                    .map_err(|error| error.cause())
                    .expect("driver retirement");
                server::reclaimed(&reports);
                Ok::<(), Infallible>(())
            },
            |address| {
                let response = request_to_eof(address, task::CASES[0].0, Duration::from_secs(3))
                    .expect("scoped response");
                assert!(response.ends_with(b"scoped response"));
            },
        )
        .expect("scoped task harness");
}

#[test]
fn retains_state_to_finish() {
    let harness = Pair::bind().expect("bind isolated listener");
    let plan = server::Plan::new(harness.addr(), Duration::from_secs(5)).build();
    harness
        .run(
            |context, listener| {
                let first = String::from("retained ");
                let second = String::from("response");
                let encoded = Cell::new(0);
                let state = task::State {
                    first: first.as_bytes(),
                    second: second.as_bytes(),
                    encoded: &encoded,
                };
                let result = server::try_serve::<task::App, _>(
                    plan,
                    context,
                    listener,
                    state,
                    server::MAX_CONNECTIONS,
                );
                assert_eq!(encoded.get(), task::CASES.len());
                result
            },
            |address| {
                for (request, status) in task::CASES {
                    let response = request_to_eof(address, request, Duration::from_secs(3))
                        .expect("task response");
                    assert!(response.starts_with(status));
                    let body = response
                        .windows(4)
                        .position(|bytes| bytes == b"\r\n\r\n")
                        .expect("response headers")
                        + 4;
                    assert_eq!(&response[body..], b"retained response");
                }
            },
        )
        .expect("task harness");
}
