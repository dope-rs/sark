use dope_test::harness::peer;

use crate::common;

use std::{str, time::Duration};

use common::{
    route::{
        chunked::peer::Peer,
        keep::{LARGE_STATIC_BODY, events::Identity},
    },
    server::{self, peer::Endpoint as _},
};

#[test]
fn rejects_resident_once() {
    use common::h1::stacks;
    use sark_core::http::payload::response::status::Code;
    use sark_h1::http::codec::canned;
    use sark_h1::wire::{Failure, output::Error};

    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let faults =
                stacks::State::default().run::<&str>(plan, context, listener, &mut Vec::new())?;
            let cause = Failure::Output(Error::Informational(Code::EARLY_HINTS));
            assert_eq!(faults, [format!("{cause:?}")]);
            Ok::<_, String>(())
        },
        |bind| {
            let rejected = bind.try_get("/resident?status=103").expect("rejection");
            assert_eq!(rejected, canned::INTERNAL_SERVER_ERROR.as_slice());
            for (status, body) in [(304, ""), (200, "body")] {
                let path = format!("/resident?status={status}");
                let reply = bind.try_get(&path).expect("resident response");
                let text = str::from_utf8(&reply).expect("response text");
                let (head, payload) = text.split_once("\r\n\r\n").expect("response head");
                assert!(head.starts_with(&format!("HTTP/1.1 {status} ")));
                assert!(head.lines().any(|line| line == "Content-Length: 4"));
                assert_eq!(payload, body);
            }
        },
    )
    .expect("observed resident responses");
}

#[test]
fn rejects_one_exchange() {
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| server::Plan::record::<&str>(plan, context, listener, &mut events),
        |bind| {
            let wire = bind
                .try_delayed(
                    &[
                        b"GET /miss",
                        b"ing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
                    ],
                    Duration::from_secs(2),
                )
                .expect("rejection");
            let response = str::from_utf8(&wire).expect("rejection text");
            assert!(response.contains("404 Not Found"), "response: {response}");
        },
    )
    .expect("observed H1 pair");

    for expected in [
        "exchange-opened",
        "request-owner-scope-closed",
        "terminal",
        "exchange-retired",
    ] {
        assert_eq!(
            events.iter().filter(|event| **event == expected).count(),
            1,
            "slow rejection must commit one {expected}: {events:?}",
        );
    }
    assert!(!events.contains(&"head-admitted"), "{events:?}");
}

#[test]
fn keeps_connection_open() {
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| server::Plan::record::<&str>(plan, context, listener, &mut events),
        |bind| {
            let socket = peer::Peer::at(bind)
                .try_read(Duration::from_secs(2))
                .expect("keep-alive peer");
            let mut peer = Peer::new(socket);
            for turn in 1..=2 {
                let (status, body) = peer
                    .try_exchange(b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n")
                    .expect("keep-alive response");
                assert_eq!(
                    (status, body.as_slice()),
                    (200, b"pong".as_slice()),
                    "request {turn}"
                );
            }

            peer.socket
                .write_all(b"GET /ping HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .expect("write closing request");
            let mut last = Vec::new();
            peer.socket
                .read_to_end(&mut last)
                .expect("read closing response");
            let last = String::from_utf8(last).expect("closing response text");
            assert!(last.contains("200 OK"), "last: {}", last);

            for (request, control) in [
                (
                    b"GET /ping HTTP/1.0\r\nHost: local\r\n\r\n".as_slice(),
                    None,
                ),
                (
                    b"GET /ping HTTP/1.0\r\nHost: local\r\nConnection: keep-alive\r\n\r\n"
                        .as_slice(),
                    Some("Connection: keep-alive"),
                ),
                (
                    b"GET /ping HTTP/1.0\r\nHost: local\r\nConnection: keep-alive, close\r\n\r\n"
                        .as_slice(),
                    None,
                ),
                (
                    b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n".as_slice(),
                    None,
                ),
                (
                    b"GET /ping HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n".as_slice(),
                    Some("Connection: close"),
                ),
            ] {
                let wire = bind.try_request(&[request]).expect("versioned response");
                let wire = str::from_utf8(&wire).expect("versioned response bytes");
                let (head, body) = wire.split_once("\r\n\r\n").expect("response head");
                assert!(
                    head.starts_with(if request.starts_with(b"GET /ping HTTP/1.0") {
                        "HTTP/1.0 200 OK\r\n"
                    } else {
                        "HTTP/1.1 200 OK\r\n"
                    })
                );
                assert_eq!(
                    head.lines().find(|line| line.starts_with("Connection:")),
                    control
                );
                assert!(!head.contains("Transfer-Encoding:"));
                assert_eq!(body, "pong");
            }
        },
    )
    .expect("observed H1 pair");

    for expected in ["session-opened", "session-established", "session-closed"] {
        assert!(events.contains(&expected), "missing {expected}: {events:?}");
    }
    for expected in [
        "exchange-opened",
        "head-admitted",
        "input-finished",
        "response-committed",
        "terminal",
        "exchange-retired",
    ] {
        assert_eq!(
            events.iter().filter(|event| **event == expected).count(),
            8,
            "unexpected {expected} sequence: {events:?}",
        );
    }
    assert!(
        !events
            .iter()
            .any(|event| matches!(*event, "response-handoff" | "response-transport-released")),
        "{events:?}"
    );
}

#[test]
fn orders_owner_release() {
    let (harness, server) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();

    harness
        .run(
            |context, listener| server::Plan::record::<Identity>(server, context, listener, &mut events),
            |bind| {
                let wire = bind.try_delayed(&[
                    b"GET /lar",
                    b"ge HTTP/1.1\r\nHo",
                    b"st: x\r\n\r\nGET /large-exact HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
                ], Duration::from_secs(2)).expect("pipelined responses");
                let response = str::from_utf8(&wire).expect("pipeline text");
                assert_eq!(
                    response.matches("200 OK").count(),
                    2,
                    "response: {response}"
                );
                assert!(response.len() >= 64 * 1024, "response too short");
                let prefix = response.len() - LARGE_STATIC_BODY.len();
                assert_eq!(response.as_bytes()[prefix..], LARGE_STATIC_BODY);
                assert_eq!(response.matches("Content-Length: 32768\r\n").count(), 2);
            },
        )
        .expect("orders_owner_release server shutdown");

    let mut events = events.into_iter();
    for id in [1, 2] {
        assert_eq!(events.next(), Some(Identity::Opened(id)));
        assert_eq!(events.next(), Some(Identity::Committed(id)));
        assert_eq!(events.next(), Some(Identity::Retired(id)));
        let Some(Identity::Handoff(sent, charge)) = events.next() else {
            panic!("missing transport handoff for exchange {id}");
        };
        assert_eq!(sent, id);
        assert!(!charge.is_empty() && charge.owners == 1);
        assert_eq!(events.next(), Some(Identity::Released(id, charge)));
    }
    assert_eq!(events.next(), Some(Identity::Closed));
    assert_eq!(events.next(), None);
}

#[test]
fn static_stays_borrowed() {
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| server::Plan::record::<&str>(plan, context, listener, &mut events),
        |bind| {
            let wire = bind.try_eof(
                b"GET /large-static HTTP/1.1\r\nHost: x\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n",
                Duration::from_secs(2)
            ).expect("static response");
            let text = str::from_utf8(&wire).expect("static text");
            let (head, body) = text.split_once("\r\n\r\n").expect("response head");
            assert!(head.contains("200 OK"));
            assert_eq!(body.as_bytes(), LARGE_STATIC_BODY);
            assert!(head.lines().any(|field| field == "content-encoding: identity"));
            assert!(!head.lines().any(|field| field == "content-encoding: gzip"));
        },
    ).expect("observed H1 pair");

    assert!(
        !events
            .iter()
            .any(|event| matches!(*event, "response-handoff" | "response-transport-released")),
        "{events:?}"
    );
}

#[test]
fn suspended_body_owns() {
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| server::Plan::record::<&str>(plan, context, listener, &mut events),
        |bind| {
            let wire = bind
                .try_delayed(
                    &[
                        b"POST /body HTTP/1.1\r\nHost: x\r\nContent-Len",
                        b"gth: 12\r\nConnection: close\r\n\r\n",
                        b"first-",
                        b"second",
                    ],
                    Duration::from_secs(2),
                )
                .expect("delayed body");
            let response = str::from_utf8(&wire).expect("body text");
            assert!(response.contains("200 OK"), "response: {response}");
            assert!(response.ends_with("body:12"), "response: {response}");
        },
    )
    .expect("observed H1 pair");

    for expected in ["exchange-opened", "head-admitted", "pre-admission-released"] {
        assert_eq!(
            events.iter().filter(|event| **event == expected).count(),
            1,
            "slow head must admit one logical exchange: {events:?}",
        );
    }
    for expected in [
        "pre-admission-reserved",
        "request-owner-acquired",
        "request-owner-scope-closed",
        "terminal",
        "exchange-retired",
        "session-closed",
    ] {
        assert!(events.contains(&expected), "missing {expected}: {events:?}");
    }
}
