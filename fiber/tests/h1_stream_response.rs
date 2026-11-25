pub mod common;

use std::{
    cell::Cell,
    convert::Infallible,
    io::{Read, Write},
    net::TcpStream,
    rc::Rc,
    time::Duration,
};

use common::{
    route::body::stream::*,
    server::{self, MAX_CONNECTIONS, Plan, peer::Endpoint as _, try_serve},
};
use dope::{
    manifold::network::wire::{self, domain},
    runtime::{executor::{self, Build as _, session}, random::HashState, topology::lending},
    core::driver::life::{creation::Attempt, domain::Teardown},
    manifold::{network::listener as native, timing::interval::Interval},
};
use dope_fiber::task::storage::scope::Brand;
use dope_test::{harness::server::Pair, scope::Run};
use sark_core::{
    deadline,
    life::{self, audit},
};
use sark_fiber::Config;

#[test]
fn pending_chunks_complete() {
    Plan::serve::<StreamPendingDispatch>(|bind| {
        const DEPTH: usize = 16;
        const RESPONSE_BYTES: usize = 117;
        let mut requests = b"GET /pipeline HTTP/1.1\r\nHost: x\r\n\r\n".repeat(DEPTH);
        requests.extend_from_slice(b"GET /stream HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let wire = server::peer::request_to_eof(bind, &requests, Duration::from_secs(2))
            .expect("pipeline followed by pending stream and EOF");
        let (fixed, resp) = wire.split_at(DEPTH * RESPONSE_BYTES);
        for reply in fixed.chunks_exact(RESPONSE_BYTES) {
            assert!(reply.starts_with(b"HTTP/1.1 200 OK\r\n"));
            assert!(reply.ends_with(b"\r\n\r\nok"));
        }
        let resp_str = String::from_utf8_lossy(resp);

        assert!(
            resp_str.starts_with("HTTP/1.1 200 OK\r\n"),
            "resp: {resp_str}"
        );
        assert!(
            resp_str
                .to_lowercase()
                .contains("transfer-encoding: chunked"),
            "resp: {resp_str}"
        );
        assert!(resp.ends_with(b"5\r\nalpha\r\n5\r\n-beta\r\n6\r\n-gamma\r\n0\r\n\r\n"));
    });
}

#[test]
fn streams_response() {
    let (harness, server) = Plan::isolated();

    harness
        .run(
            |context, listener| {
                try_serve::<StreamDispatch, _>(
                    server,
                    context,
                    listener,
                    State(|result| result.expect("stream response")),
                    MAX_CONNECTIONS,
                )
            },
            |bind| {
                let response = bind.try_get("/stream").expect("complete stream");
                assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
                assert!(String::from_utf8_lossy(&response).to_lowercase().contains("transfer-encoding: chunked"));
                assert!(response.ends_with(b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"));
                let response = bind.try_get("/arrays").expect("complete array stream");
                assert!(response.ends_with(b"6\r\nhello \r\n6\r\nworld!\r\n0\r\n\r\n"));
                for version in ["HTTP/1.0", "HTTP/1.1"] {
                    let request = format!(
                        "GET /absent {version}\r\nHost: x\r\nConnection: close\r\n\r\n",
                    );
                    let wire = server::peer::request_to_eof(
                        bind, request.as_bytes(), Duration::from_secs(2),
                    ).expect("absent stream");
                    let wire = std::str::from_utf8(&wire).expect("response headers");
                    assert!(wire.starts_with(&format!("{version} 200 OK\r\n")));
                    assert!(wire.contains("Content-Length: 0\r\n"));
                    assert!(!wire.to_ascii_lowercase().contains("transfer-encoding:"));
                    assert!(wire.ends_with("\r\n\r\n"));
                }
                let mut sock = TcpStream::connect(bind).expect("connect body stream");
                sock.set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("connected socket must accept a read timeout");
                sock.write_all(
                    b"POST /echo HTTP/1.1\r\nHost: x\r\nx-echo: borrowed\r\nContent-Length: 11\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
                )
                .expect("connected socket must accept the echo headers");
                let mut interim = Vec::new();
                let mut chunk = [0u8; 256];
                while !interim.ends_with(b"\r\n\r\n") {
                    let count = sock.read(&mut chunk).expect("read 100 Continue");
                    assert!(count > 0, "connection closed before 100 Continue");
                    interim.extend_from_slice(&chunk[..count]);
                }
                assert_eq!(interim, b"HTTP/1.1 100 Continue\r\n\r\n");

                sock.write_all(b"hello world")
                    .expect("connected socket must accept the echo body");
                let mut response = Vec::new();
                while !response.ends_with(b"0\r\n\r\n") {
                    let count = sock.read(&mut chunk).expect("read streamed echo");
                    assert!(count > 0, "connection closed before streamed echo");
                    response.extend_from_slice(&chunk[..count]);
                }
                assert!(
                    response.windows(6).any(|window| window == b"200 OK"),
                    "missing streamed success: {}",
                    String::from_utf8_lossy(&response),
                );
                assert!(
                    response
                        .windows(b"x-echo: borrowed".len())
                        .any(|window| window.eq_ignore_ascii_case(b"x-echo: borrowed")),
                    "missing borrowed response header: {}",
                    String::from_utf8_lossy(&response),
                );
                assert!(
                    response.ends_with(b"b\r\nhello world\r\n0\r\n\r\n"),
                    "request body was not streamed unchanged: {}",
                    String::from_utf8_lossy(&response),
                );
            },
        )
        .expect("harness");
    let (harness, server) = Plan::isolated();
    harness.run(
        |context, listener| {
            let invoked = Cell::new(false);
            let result = try_serve::<StreamDispatch, _>(
                server, context, listener,
                State(|result| {
                    invoked.set(true);
                    result.expect("echo response")
                }),
                0,
            );
            assert!(!invoked.get());
            result
        },
        |bind| {
            let response = server::peer::request_to_eof(
                bind,
                b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx",
                Duration::from_secs(2),
            ).expect("rejected stream admission");
            assert_eq!(
                response,
                sark_http::h1::codec::canned::SERVICE_UNAVAILABLE.as_slice(),
            );
        },
    ).expect("harness");
}

#[test]
fn late_failure_closes() {
    for (method, path, version) in [
        ("GET", "/direct", "HTTP/1.1"),
        ("GET", "/later", "HTTP/1.1"),
        ("HEAD", "/later", "HTTP/1.1"),
        ("HEAD", "/direct", "HTTP/1.0"),
        ("GET", "/direct", "HTTP/1.0"),
    ] {
        let pair = Pair::bind().expect("listener");
        let plan = Plan::new(pair.addr(), Duration::from_secs(10))
            .build()
            .policy(
                deadline::config::Config::try_new(deadline::Phase::Total, Duration::from_secs(10))
                    .expect("deadline"),
            );
        pair.check(
            |context, listener| {
                let cause = String::from("read-failed");
                let trace = Rc::new(common::route::body::Trace::default());
                let state = Failure { cause: &cause, trace: Rc::clone(&trace) };
                let diagnostics = Cell::new(None);
                let events = Cell::new(Vec::new());
                let snapshots = Cell::new(Vec::new());
                let mut reports = Plan::try_reports(&plan).expect("claims");
                let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
                let mut done = session::Completion::new();
                let mut attempt = Attempt::new();
                let generation = match context.try_build(&mut attempt, layout) {
                    Ok(generation) => generation,
                    Err(cause) => Err(cause.kind()).expect("driver creation"),
                };
                let mut teardown = Teardown::default();
                let result = executor::enter(
                    generation, &mut teardown, (),
                    Run::new(|_, mut session| Brand::with(|brand| {
                        let (install, deadline) = plan.into_install(domain::Local::new(wire::Identity));
                        let hash = HashState::new(&session.driver(), native::Domain::for_listener(0));
                        let prepared = install.prepare(hash, &mut session.driver()).expect("listener preparation");
                        let binding = prepared.binding(session.driver().driver_ref());
                        let app = StreamFailureDispatch::try_with_observer(
                            brand, &state, Config::new(MAX_CONNECTIONS),
                            Observer { events: &events, snapshots: &snapshots, diagnostics: &diagnostics },
                            binding, deadline, &clock,
                        ).expect("stream app");
                        let mut watch = native::Watch::new();
                        let (watch_ref, wait) = watch.split();
                        let listener = prepared.build(app, watch_ref, &mut session.driver()).expect("listener build");
                        let date = Interval::<dope::core::driver::route::KeyTag<1>>::every_second(&mut session.driver()).expect("Date interval");
                        let root = sark_h1::server::run::Root::new(listener, &clock, date);
                        let completed = match session.admit(None) {
                            Ok(session) => session.drive_until::<_, _, Infallible, _>(root, wait),
                            Err(failed) => {
                                drop(root);
                                drop(wait);
                                failed.complete()
                            }
                        };
                        let completed = completed.finish(&mut done);
                        watch.finish(completed)
                            .as_ref().map_err(|error| match error {
                                lending::Error::Build(never) => match *never {},
                                lending::Error::Run(cause) => cause.cause(),
                            })
                            .expect("session").as_ref().expect("drive");
                    })),
                    server::reporting(&mut reports),
                );
                result.as_ref().map_err(|error| error.cause()).expect("retirement");
                assert!(reports.events().expect("reclaimed resources").is_empty());
                assert_eq!(trace.polls.get(), if method == "HEAD" || version == "HTTP/1.0" { 0 } else { 4 });
                assert_eq!(trace.drops.get(), 1);
                assert!(!trace.moved.get());
                let expected = if version == "HTTP/1.0" && method != "HEAD" {
                    Some(format!("{:?}", sark_h1::wire::Failure::Output(
                        sark_h1::wire::output::Error::StreamingVersion(
                            sark_http::h1::head::line::Version::Ten,
                        ),
                    )))
                } else {
                    (method != "HEAD").then(|| format!("{cause:?}"))
                };
                assert_eq!(diagnostics.into_inner(), expected);
                let mut snapshots = snapshots.into_inner();
                assert!(snapshots.last().expect("final audit").is_zero(
                    common::route::keep::events::OWNERS.union(audit::Capability::TASK_COMPLETION_SLOTS),
                ));
                if method == "GET" && path == "/later" {
                    assert_eq!(events.into_inner(), [
                        Event::Ready, Event::Committed, Event::Terminal(life::Outcome::Rejected), Event::Retired,
                    ]);
                    snapshots.retain(|snapshot| snapshot.capabilities() == audit::Capability::TASK_COMPLETION_SLOTS);
                    snapshots.dedup();
                    assert_eq!(snapshots, [audit::Snapshot::default().task_slots(1), audit::Snapshot::default().task_slots(0)]);
                }
                Ok::<_, Infallible>(())
            },
            |address| {
                let mut socket = TcpStream::connect(address).expect("connect");
                socket.set_read_timeout(Some(Duration::from_secs(3))).expect("timeout");
                let request = if version == "HTTP/1.0" {
                    format!("{method} {path} {version}\r\nHost: stream\r\nConnection: close\r\n\r\n")
                } else if method == "HEAD" {
                    format!("HEAD {path} HTTP/1.1\r\nHost: stream\r\nConnection: close\r\n\r\n")
                } else {
                    format!("GET {path} HTTP/1.1\r\nHost: stream\r\n\r\nGET /later HTTP/1.1\r\nHost: stream\r\nConnection: close\r\n\r\n")
                };
                socket.write_all(request.as_bytes()).expect("request");
                let mut response = String::new();
                socket.read_to_string(&mut response).expect("real EOF after response");
                if version == "HTTP/1.0" && method != "HEAD" {
                    assert_eq!(
                        response.as_bytes(),
                        sark_http::h1::codec::canned::INTERNAL_SERVER_ERROR.as_slice(),
                    );
                    return;
                }
                assert!(response.starts_with(&format!("{version} 200 ")), "{response}");
                assert_eq!(response.matches(version).count(), 1, "{response}");
                let (_, body) = response.split_once("\r\n\r\n").expect("response head");
                assert_eq!(body, if method == "HEAD" { "" } else { "c\r\nbefore-error\r\n" });
            },
            |result| result.expect("server"),
        ).expect("pair");
    }
}
