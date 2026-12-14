use dope::core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_test::harness::peer::Error;
use std::{
    io::Write,
    net::TcpStream,
    thread,
    time::{Duration, Instant},
};

use crate::common::{
    route::{
        body::stream::HeadOnly,
        chunked::{peer::Peer, wire::Request},
        glue::storage::{self, GlobalBudgetApp, MixedStorageApp},
    },
    server::{MAX_CONNECTIONS, Plan, Retained, peer::Endpoint as _},
};

#[test]
fn serves_unqueued_head() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| Plan::serve::<HeadOnly>(plan, context, listener),
        |bind| {
            let length = u64::MAX;
            let request =
                format!("HEAD /?n={length} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
            let wire = bind
                .try_eof(request.as_bytes(), Duration::from_secs(2))
                .expect("HEAD");
            let (head, body) = str::from_utf8(&wire)
                .expect("response")
                .split_once("\r\n\r\n")
                .expect("head");
            let declared = format!("content-length: {length}");
            assert!(head.starts_with("HTTP/1.1 200 "));
            assert!(
                head.lines()
                    .any(|line| line.eq_ignore_ascii_case(&declared))
            );
            assert!(body.is_empty());
        },
    )
    .expect("direct HEAD");
}

#[test]
fn heterogeneous_routes() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<MixedStorageApp>(plan, context, listener, MAX_CONNECTIONS)
        },
        |bind| {
            for (path, expected) in [
                ("/narrow", "narrow"),
                ("/wide", "wide"),
                ("/stream", "stream"),
            ] {
                let wire = bind
                    .try_eof(&Request::new(path).get(), Duration::from_secs(2))
                    .expect("route response");
                let response = str::from_utf8(&wire).expect("route text");
                assert!(response.contains("200 OK"), "{path}: {response}");
                assert!(response.contains(expected), "{path}: {response}");
            }
        },
    )
    .expect("retained server");
}

#[test]
fn quota_isolated() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<MixedStorageApp>(plan, context, listener, 3)
        },
        |bind| {
            let (status, held) = Peer::try_quota(bind, storage::HELD).expect("origin");
            assert_eq!(status, 200);
            let (status, sibling) = Peer::try_quota(bind, storage::SIBLING).expect("sibling");
            assert_eq!(status, 200);
            assert_eq!(Peer::try_quota(bind, storage::HELD).expect("busy").0, 503);
            Backend::reset::<Error>(held.socket).expect("cancel held stream");

            let deadline = Instant::now() + Duration::from_secs(2);
            let next = loop {
                let (status, peer) = Peer::try_quota(bind, storage::HELD).expect("retry");
                if status == 200 {
                    break peer;
                }
                assert_eq!(status, 503);
                assert!(Instant::now() < deadline, "missing route refund");
                thread::sleep(Duration::from_millis(10));
            };
            for path in [storage::SIBLING, storage::HELD] {
                assert_eq!(Peer::try_quota(bind, path).expect("route limit").0, 503);
            }
            drop((next, sibling));
        },
    )
    .expect("retained server");
}

#[test]
fn quota_is_reusable() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<GlobalBudgetApp>(plan, context, listener, 1)
        },
        |bind| {
            {
                let mut held = TcpStream::connect(bind).expect("connect held task");
                held.set_nodelay(true).expect("configure held task socket");
                held.write_all(storage::HELD)
                    .expect("write held task request");

                for request in [storage::QUICK, storage::STREAM] {
                    let wire = bind
                        .try_eof(request, Duration::from_secs(2))
                        .expect("global limit");
                    assert!(wire.starts_with(b"HTTP/1.1 503 "));
                }

                for (json, status) in [("{}", 400), (r#"{"value":"ok"}"#, 503)] {
                    let wire = Request::new("/json").fixed(json.as_bytes());
                    assert_eq!(
                        Peer::try_quota(bind, &wire).expect("JSON rejection").0,
                        status
                    );
                }

                Backend::reset::<Error>(held).expect("reset held task connection");
            }

            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                let wire = bind
                    .try_eof(storage::STREAM, Duration::from_secs(2))
                    .expect("retry response");
                let response = str::from_utf8(&wire).expect("ASCII response");
                if response.starts_with("HTTP/1.1 200 OK") {
                    assert!(response.contains("stream"), "response: {response}");
                    break;
                }
                assert!(
                    response.starts_with("HTTP/1.1 503 "),
                    "response: {response}"
                );
                assert!(
                    Instant::now() < deadline,
                    "closed task did not return its global admission slot",
                );
                thread::sleep(Duration::from_millis(10));
            }
        },
    )
    .expect("retained server");
}
