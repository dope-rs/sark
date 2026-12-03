use sark_fiber::server::Serve as _;
pub mod common;

use std::{cell::Cell, convert::Infallible, marker::PhantomData, time::Duration};

use common::{
    client,
    route::glue::task::{self, generics},
    server::{self, peer::request_to_eof},
};
use dope::manifold::network::wire;
use dope::{
    core::{
        driver::route::KeyTag,
        executor::{Build as _, session::Session},
        io::Report as _,
    },
    manifold::{network::listener, timing::interval::Interval},
    runtime::random::HashState,
};
use dope_test::harness::server::Pair;
use o3::base::cell::region::Token;
use sark_core::life::mode::Disabled;
use sark_fiber::Config;
use sark_h1::server::run::Root;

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
                let mut reports = server::Plan::try_reports(&plan).expect("retirement plan");
                generics::App::serve(
                    plan.with_bound(listener),
                    context,
                    state,
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut reports,
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("server execution");
                for event in reports.into_events().expect("native reclamation") {
                    client::Shutdown.report(event);
                }
                assert_eq!(encoded.get(), 1);
                Ok::<(), Infallible>(())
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
                let mut reports = server::Plan::try_reports(&plan).expect("retirement plan");
                let (plan, clock, layout) = plan
                    .with_bound(listener)
                    .prepare()
                    .expect("server resources");
                let exec = match context.try_build(layout) {
                    Ok(native) => native,
                    Err(error) => panic!("driver creation: {:?}", error.kind()),
                };
                exec.run(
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
                        Token::scope(|brand| {
                            let (install, deadline) = plan.into_install(wire::Identity);
                            let hash = HashState::new(
                                &session.driver(),
                                listener::Domain::for_listener(0),
                            );
                            let prepared = install
                                .prepare(hash, &mut session.driver())
                                .expect("listener preparation");
                            let binding = prepared.binding(session.driver().driver_ref());
                            let app = generics::ScopedApp::try_new(
                                brand,
                                &state,
                                Config::new(server::MAX_CONNECTIONS),
                                Disabled,
                                binding,
                                deadline,
                                &clock,
                            )
                            .expect("scoped app");
                            let mut watch = listener::Watch::new();
                            let (watcher, wait) = watch.split();
                            let listener = prepared
                                .build(app, watcher, &mut session.driver())
                                .expect("listener build");
                            let date = Interval::<KeyTag<1>>::every_second(&mut session.driver())
                                .expect("Date interval");
                            let root = Root::new(listener, &clock, date);
                            let done = Session::run(session, root, |app| app.drive_until(wait));
                            watch
                                .finish(done)
                                .as_ref()
                                .map_err(|error| error.cause())
                                .expect("session")
                                .as_ref()
                                .expect("drive");
                        });
                        assert_eq!(encoded.get(), 1);
                        assert_eq!(state.observed.get(), Some("independent"));
                    },
                    &mut reports,
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("driver retirement");
                for event in reports.into_events().expect("native reclamation") {
                    client::Shutdown.report(event);
                }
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
                let mut reports = server::Plan::try_reports(&plan).expect("retirement plan");
                task::App::serve(
                    plan.with_bound(listener),
                    context,
                    state,
                    sark_fiber::Config::new(server::MAX_CONNECTIONS),
                    &mut reports,
                )
                .as_ref()
                .map_err(|error| error.cause())
                .expect("server execution");
                for event in reports.into_events().expect("native reclamation") {
                    client::Shutdown.report(event);
                }
                assert_eq!(encoded.get(), task::CASES.len());
                Ok::<(), Infallible>(())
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
