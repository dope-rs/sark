use dope::{
    core::driver::{life::{creation::Attempt, domain::Teardown}, route::KeyTag, settings::{self, claim::Needs}},
    manifold::{self, network::listener},
    core::{executor::{self, Build as _}, topology::lending},
};
pub mod common;

use sark_grpc::server::runtime::run::Application;

use std::{
    cell::Cell,
    convert::Infallible,
    time::{Duration, Instant},
};

use dope::{
    core::driver::route::{FrameworkTag, Tag, kind},
    core::executor::session,
};
use dope_test::{
    harness::{
        server::Pair,
        signals::{LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use sark_grpc::server::{
    Bank,
    config::{Limits, Output},
};

use crate::common::{
    grpc::{
        call::egress::{reply::Reply, streams},
        settings::Settings,
    },
};

#[test]
fn bidi_ingress() {
    let harness = Pair::bind().expect("gRPC bidi harness");
    let config = Settings::new(
        harness.addr(),
        Limits::default()
            .with_output(Output::try_new(1, 9).expect("one-message bidi output budget")),
    );

    harness
        .run(
            move |context, listener| {
                let drops = LocalGate::new();
                let dropped = drops.handle();
                let handler = streams::Echo(Some(dropped));
                let bank = Bank::try_new(config.connections.count(), config.limits)
                    .expect("gRPC readiness bank");
                let recipe = Application::new(handler, &bank);
                let plan = config.h2::<KeyTag<0>>().expect("H2 plan").with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
                    .expect("server resources");
                let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                let mut finish = session::Completion::new();
                let mut attempt = Attempt::new();
                let mut teardown = Teardown::default();
                let generation = context.try_build(&mut attempt, layout)
                    .unwrap_or_else(|cause| panic!("driver: {:?}", cause.kind()));
                let outcome = executor::enter(
                    generation, &mut teardown, (),
                    dope_test::scope::Run::new(|_, mut session| {
                        let mut watch = listener::Watch::new();
                        let completed = {
                            let (watch, wait) = watch.split();
                            let native = Settings::bind(plan, recipe, listener::handler::failures::Close, watch, &mut session.driver())
                                .map_err(lending::Error::Build)?;
                            match session.admit(None) {
                                Ok(session) => session.with_app(manifold::app::Host::new(native), |app| {
                                    let result = app.drive_until(wait);
                                    assert_eq!(dropped.hits(), 1);
                                    result
                                }),
                                Err(failed) => failed.complete(),
                            }
                        };
                        watch.finish(completed.finish(&mut finish))
                    }),
                    |event| reports.push(event),
                );
                match &outcome {
                    Ok(Ok(result)) => { result.as_ref().expect("gRPC execution"); }
                    Ok(Err(lending::Error::Build(cause))) => panic!("gRPC construction: {cause:?}"),
                    Ok(Err(lending::Error::Run(cause))) => panic!("gRPC session: {:?}", cause.cause()),
                    Err(cause) => panic!("gRPC native retirement: {:?}", cause.cause()),
                }
                drop(outcome);
                assert!(
                    reports.events().expect("retirement owners").is_empty(),
                    "unexpected server retirement: {reports:?}"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let reply = Reply::try_exchange(address, b"/proof/Chat", &[b"one", b"two"], true)
                    .expect("gRPC exchange");
                assert_eq!(reply.messages, vec![b"eno".to_vec(), b"owt".to_vec()]);
            },
        )
        .expect("bidi E2E");
}
#[test]
fn late_ingress() {
    let harness = Pair::bind().expect("gRPC early-completion harness");
    let config = Settings::new(harness.addr(), Limits::default());

    harness
        .run(
            move |context, listener| {
                let drops = LocalGate::new();
                let dropped = drops.handle();
                let ingress = Cell::new(0);
                let polls = Cell::new(0);
                let error = Cell::new(None);
                let handler = streams::Early(streams::BidiCounts::new(dropped, &ingress, &polls, &error));
                let bank = Bank::try_new(config.connections.count(), config.limits)
                    .expect("gRPC readiness bank");
                let recipe = Application::new(handler, &bank);
                let plan = config.h2::<KeyTag<0>>().expect("H2 plan").with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
                    .expect("server resources");
                let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                let mut finish = session::Completion::new();
                let mut attempt = Attempt::new();
                let mut teardown = Teardown::default();
                let generation = context.try_build(&mut attempt, layout)
                    .unwrap_or_else(|cause| panic!("driver: {:?}", cause.kind()));
                let outcome = executor::enter(
                    generation, &mut teardown, (),
                    dope_test::scope::Run::new(|_, mut session| {
                        let mut watch = listener::Watch::new();
                        let completed = {
                            let (watch, wait) = watch.split();
                            let native = Settings::bind(plan, recipe, listener::handler::failures::Close, watch, &mut session.driver())
                                .map_err(lending::Error::Build)?;
                            match session.admit(None) {
                                Ok(session) => session.with_app(manifold::app::Host::new(native), |app| {
                                    let result = app.drive_until(wait);
                                    assert_eq!(dropped.hits(), 1);
                                    assert_eq!(ingress.get(), 0);
                                    assert_eq!(error.get(), None);
                                    assert_eq!(polls.get(), 1);
                                    result
                                }),
                                Err(failed) => failed.complete(),
                            }
                        };
                        watch.finish(completed.finish(&mut finish))
                    }),
                    |event| reports.push(event),
                );
                match &outcome {
                    Ok(Ok(result)) => { result.as_ref().expect("gRPC execution"); }
                    Ok(Err(lending::Error::Build(cause))) => panic!("gRPC construction: {cause:?}"),
                    Ok(Err(lending::Error::Run(cause))) => panic!("gRPC session: {:?}", cause.cause()),
                    Err(cause) => panic!("gRPC native retirement: {:?}", cause.cause()),
                }
                drop(outcome);
                assert_eq!(error.get(), None);
                assert!(
                    reports.events().expect("retirement owners").is_empty(),
                    "unexpected server retirement: {reports:?}"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let reply = Reply::try_exchange(address, b"/proof/Early", &[b"late"], true)
                    .expect("gRPC exchange");
                assert!(reply.messages.is_empty());
            },
        )
        .expect("early terminal E2E");
}
#[test]
fn bidi_timer() {
    let harness = Pair::bind().expect("gRPC deferred-output harness");
    let config = Settings::new(harness.addr(), Limits::default());

    harness
        .run(
            move |context, listener| {
                let drops = LocalGate::new();
                let dropped = drops.handle();
                let ingress = Cell::new(0);
                let polls = Cell::new(0);
                let error = Cell::new(None);
                let handler = streams::Wake(streams::BidiCounts::new(dropped, &ingress, &polls, &error));
                let bank = Bank::try_new(config.connections.count(), config.limits)
                    .expect("gRPC readiness bank");
                let recipe = Application::new(handler, &bank);
                let plan = config.h2::<KeyTag<0>>().expect("H2 plan").with_bound(listener);
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.apply_to(settings::Config::for_profile::<manifold::timing::Throughput>()))
                    .expect("server resources");
                let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
                let mut finish = session::Completion::new();
                let mut attempt = Attempt::new();
                let mut teardown = Teardown::default();
                let generation = context.try_build(&mut attempt, layout)
                    .unwrap_or_else(|cause| panic!("driver: {:?}", cause.kind()));
                let outcome = executor::enter(
                    generation, &mut teardown, (),
                    dope_test::scope::Run::new(|_, mut session| {
                        let mut watch = listener::Watch::new();
                        let completed = {
                            let (watch, wait) = watch.split();
                            let native = Settings::bind(plan, recipe, listener::handler::failures::Close, watch, &mut session.driver())
                                .map_err(lending::Error::Build)?;
                            match session.admit(None) {
                                Ok(session) => session.with_app(manifold::app::Host::new(native), |app| {
                                    let result = app.drive_until(wait);
                                    assert_eq!(dropped.hits(), 1);
                                    assert_eq!(ingress.get(), 0);
                                    assert_eq!(error.get(), None);
                                    assert_eq!(polls.get(), 3);
                                    result
                                }),
                                Err(failed) => failed.complete(),
                            }
                        };
                        watch.finish(completed.finish(&mut finish))
                    }),
                    |event| reports.push(event),
                );
                match &outcome {
                    Ok(Ok(result)) => { result.as_ref().expect("gRPC execution"); }
                    Ok(Err(lending::Error::Build(cause))) => panic!("gRPC construction: {cause:?}"),
                    Ok(Err(lending::Error::Run(cause))) => panic!("gRPC session: {:?}", cause.cause()),
                    Err(cause) => panic!("gRPC native retirement: {:?}", cause.cause()),
                }
                drop(outcome);
                assert_eq!(error.get(), None);
                assert!(
                    reports.events().expect("retirement owners").is_empty(),
                    "unexpected server retirement: {reports:?}"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let started = Instant::now();
                let reply = Reply::try_exchange(address, b"/proof/Wake", &[], false)
                    .expect("gRPC exchange");
                assert_eq!(reply.messages, vec![b"wake".to_vec()]);
                assert!(started.elapsed() >= Duration::from_millis(5));
            },
        )
        .expect("driver-timer bidi E2E");
}
