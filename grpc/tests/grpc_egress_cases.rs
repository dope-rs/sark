use dope::{
    core::driver::{life::{creation::Attempt, domain::Teardown}, route::KeyTag, settings::{self, claim::Needs}},
    manifold::{self, network::listener},
    core::{executor::{self, Build as _}, topology::lending},
};
pub mod common;

use sark_grpc::server::runtime::run::Application;

use common::grpc::settings::Error as ServeError;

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
use sark_core::manifold::stream::Section;
use sark_grpc::{
    Code, Status,
    server::{
        Bank,
        config::{Limits, Output},
    },
};

use crate::common::{
    codec::Bytes,
    grpc::{
        call::egress::{capacity::Waiters, failure, reply::Reply, streams},
        settings::Settings,
    },
};

#[test]
fn backpressure() {
    let harness = Pair::bind().expect("gRPC server-streaming harness");
    let config = Settings::new(
        harness.addr(),
        Limits::default()
            .with_output(Output::try_new(1, 13).expect("one-message server-stream output budget")),
    );

    harness
        .run(
            move |context, listener| {
                let drops = LocalGate::new();
                let dropped = drops.handle();
                let mut requests = streams::Observed::new(Vec::new());
                let handler = streams::Backpressure(&requests, dropped);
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
                                    let mut observed = requests.take();
                                    let request = observed.pop();
                                    let repeated = !observed.is_empty();
                                    requests.set(observed);
                                    let (body, metadata, fields) = request.expect("request");
                                    fields.expect("response metadata");
                                    assert!(!repeated, "request repeated");
                                    assert_eq!(body, b"request");
                                    assert_eq!(
                                        metadata.as_deref(),
                                        Some(b"retained-through-response".as_slice())
                                    );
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
                    requests.get_mut().is_empty(),
                    "request repeated after completion"
                );
                assert!(
                    reports.events().expect("retirement owners").is_empty(),
                    "unexpected server retirement: {reports:?}"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let reply = Reply::try_exchange(address, b"/proof/Stream", &[b"request"], true)
                    .expect("gRPC exchange");
                let initial = reply.headers.iter().any(|(section, fields)| {
                    matches!(section, Section::Initial)
                        && fields.get(b"x-owner-initial") == Some(b"retained".as_slice())
                });
                let trailing = reply.headers.iter().any(|(section, fields)| {
                    matches!(section, Section::Trailing)
                        && fields.get(b"x-owner-trailer") == Some(b"retained".as_slice())
                });
                assert_eq!(reply.messages, vec![vec![0; 8], vec![1; 8], vec![2; 8]],);
                assert!(initial, "initial metadata crossed the real H2 connection");
                assert!(trailing, "trailing metadata crossed the real H2 connection");
            },
        )
        .expect("server-streaming E2E");
}
#[test]
fn status() {
    let harness = Pair::bind().expect("gRPC generated-status harness");
    let config = Settings::new(harness.addr(), Limits::default());

    harness
        .run(
            move |context, listener| {
                let mut requests = Cell::new(Vec::new());
                let handler = streams::Failure(&requests);
                let bank = Bank::try_new(config.connections.count(), config.limits)
                    .map_err(ServeError::Bank)?;
                let retired = config.try_serve_on(
                    Application::new(handler, &bank),
                    context,
                    listener,
                    |cause| panic!("{cause:?}"),
                )
                    .expect("gRPC readiness bank");
                assert!(
                    retired.is_empty(),
                    "unexpected server retirement: {retired:?}"
                );
                assert_eq!(requests.get_mut().as_slice(), &[b"request".to_vec()]);
                Ok::<(), ServeError>(())
            },
            |address| {
                let reply = Reply::try_exchange(address, b"/proof/Status", &[b"request"], true)
                    .expect("gRPC exchange");
                let (_, fields) = reply
                    .headers
                    .iter()
                    .find(|(section, fields)| {
                        *section == Section::Trailing && fields.get(b"grpc-status").is_some()
                    })
                    .expect("generated status trailer crossed TCP/H2");
                let status = Status::from_fields(fields).expect("generated status fields decode");
                assert_eq!(status.code(), Code::InvalidArgument);
                assert_eq!(status.message(), None);
                assert!(reply.messages.is_empty());
            },
        )
        .expect("generated status TCP E2E");
}
#[test]
fn encode_rollback() {
    let pair = Pair::bind().expect("codec rollback server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let codes = Cell::new([None; 2]);
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(failure::Encoded(&codes), &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(codes.get(), [Some(Code::DataLoss); 2]);
            Ok::<_, ServeError>(())
        },
        |address| {
            let mut waiters = Waiters::try_pair(address).expect("paired codec requests");
            waiters.try_window(64).expect("response credit");
            let [(failed, status), (kept, ready)] =
                waiters.try_read().expect("paired codec responses");
            assert_eq!(status.expect("codec failure").code(), Code::DataLoss);
            assert!(failed.is_empty());
            assert_eq!(ready.expect("healthy sibling").code(), Code::Ok);
            assert_eq!(
                Bytes::try_messages(&kept).expect("preserved staged response"),
                [b"kept".to_vec()]
            );
        },
    )
    .expect("codec rollback");
}

#[test]
fn stream_timer() {
    let harness = Pair::bind().expect("gRPC server-stream deferred-output harness");
    let config = Settings::new(harness.addr(), Limits::default());

    harness
        .run(
            move |context, listener| {
                let drops = LocalGate::new();
                let dropped = drops.handle();
                let polls = Cell::new(0);
                let error = Cell::new(None);
                let mut requests = Cell::new(Vec::new());
                let handler = streams::Timed(&requests, streams::Counts::new(dropped, &polls, &error));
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
                assert_eq!(requests.get_mut().as_slice(), &[b"request".to_vec()]);
                assert!(
                    reports.events().expect("retirement owners").is_empty(),
                    "unexpected server retirement: {reports:?}"
                );
                Ok::<(), Infallible>(())
            },
            move |address| {
                let started = Instant::now();
                let reply = Reply::try_exchange(address, b"/proof/WakeServer", &[b"request"], true)
                    .expect("gRPC exchange");
                assert_eq!(reply.messages, vec![b"wake".to_vec()]);
                assert!(started.elapsed() >= Duration::from_millis(5));
            },
        )
        .expect("driver-timer server-stream E2E");
}
