pub mod common;

use std::{
    cell::Cell,
    convert::Infallible,
    io::{Read, Write},
    net::{Shutdown, TcpStream},
    thread,
    time::Duration,
};

use common::{
    route::keep::events::REJECTED_REQUESTS,
    server,
};
use sark_http::h1::head::MAX_BYTES;

#[test]
fn rejects_head_once() {
    const COLD: &[u8] = b"GET /missing HTTP/1.1\r\n";
    let mut fields = [Vec::new(), Vec::new()];
    for (field, extra) in fields.iter_mut().zip([0, 1]) {
        let limit = MAX_BYTES + extra - COLD.len();
        field.extend_from_slice(b"Host: local\r\n");
        while limit - field.len() > 2 {
            let width = (limit - field.len() - 10).min(1024);
            field.extend_from_slice(b"x-pad:");
            field.resize(field.len() + width, b'x');
            field.extend_from_slice(b"\r\n");
        }
        field.extend_from_slice(b"\r\n");
    }
    let extra = [
        (
            b"POST /body HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: ".as_slice(),
            b"gzip, chunked\r\n\r\n".as_slice(),
            b"501 ".as_slice(),
        ),
        (
            b"POST /missing HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: ".as_slice(),
            b"gzip, chunked\r\n\r\n".as_slice(),
            b"400 ".as_slice(),
        ),
        (COLD, fields[0].as_slice(), b"404 ".as_slice()),
        (COLD, fields[1].as_slice(), b"413 ".as_slice()),
    ];
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| {
            let faults = server::Plan::try_observe::<&str>(
                plan,
                context,
                listener,
                Cell::from_mut(&mut events),
            )
            .expect("prepare listener");
            let (pairs, tail) = faults.as_chunks::<2>();
            assert!(!faults.is_empty(), "{faults:?}");
            assert!(pairs.iter().all(|[first, second]| first == second), "{faults:?}");
            assert!(tail.is_empty(), "{faults:?}");
            Ok::<_, Infallible>(())
        },
        |address| {
            let cases = REJECTED_REQUESTS
                .into_iter()
                .map(|(prefix, suffix)| (prefix, suffix, b"400 ".as_slice()))
                .chain(extra);
            for (prefix, suffix, status) in cases {
                for split in [false, true] {
                    let mut socket = TcpStream::connect(address).expect("connect");
                    socket
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .expect("response deadline");
                    if split {
                        socket.write_all(prefix).expect("pending head");
                        thread::sleep(Duration::from_millis(20));
                        socket.write_all(suffix).expect("rejected continuation");
                    } else {
                        socket
                            .write_all(&[prefix, suffix].concat())
                            .expect("rejected request");
                    }
                    let mut response = Vec::new();
                    socket.read_to_end(&mut response).expect("closed response");
                    assert!(response.starts_with(b"HTTP/1.1 "));
                    assert_eq!(response.get(9..13), Some(status));
                }
            }
        },
    )
    .expect("observed H1 pair");

    let events: Vec<_> = events
        .into_iter()
        .filter(|event| {
            matches!(
                *event,
                "exchange-opened"
                    | "request-owner-scope-closed"
                    | "terminal"
                    | "exchange-retired"
                    | "session-closed"
            )
        })
        .collect();
    let mut groups = events.split_inclusive(|event| *event == "session-closed");
    for _ in 0..(REJECTED_REQUESTS.len() + extra.len()) * 2 {
        assert_eq!(
            groups.next(),
            Some(
                [
                    "exchange-opened",
                    "request-owner-scope-closed",
                    "terminal",
                    "exchange-retired",
                    "session-closed",
                ]
                .as_slice()
            ),
        );
    }
    assert!(groups.next().is_none(), "unexpected request lifecycle");
}

#[test]
fn closes_partial_head_at_eof() {
    let (pair, plan) = server::Plan::isolated().expect("isolated listener");
    let mut events = Vec::new();
    pair.run(
        |context, listener| {
            server::Plan::try_observe::<&str>(plan, context, listener, Cell::from_mut(&mut events))
                .expect("prepare listener");
            Ok::<_, Infallible>(())
        },
        |address| {
            let mut socket = TcpStream::connect(address).expect("connect");
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("close deadline");
            socket
                .write_all(b"GET /missing HTTP/1.1\r\nHost: lo")
                .expect("pending head");
            thread::sleep(Duration::from_millis(20));
            socket.shutdown(Shutdown::Write).expect("half close");
            let mut response = Vec::new();
            socket.read_to_end(&mut response).expect("prompt close");
            assert!(response.is_empty(), "{response:?}");
        },
    )
    .expect("observed H1 pair");
}
