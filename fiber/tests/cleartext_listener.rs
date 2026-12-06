pub mod common;

use std::{
    cell::Cell,
    io::{ErrorKind, Read, Write},
    net::Shutdown,
    time::Duration,
};

use common::{
    h2::{
        peer::Peer,
        plain::{self, OwnedRpc},
        tls::UNARY,
    },
    route::body::tunnels::{Duplex, State, WEBSOCKET_FRAMES, WEBSOCKET_OPENING, WEBSOCKET_REPLY},
    server::peer::{Endpoint as _, Receive as _, Response as _},
};
use dope_test::harness::server::Pair;
use sark_http::preface::CLIENT;

const GRPC_REPLY: &[u8] = b"\0\0\0\0\x18\x08\x01\x12\x14abcdefghijklmnopqrst";

#[test]
fn selects_protocol_owners() {
    Pair::bind()
        .expect("listener")
        .check(
            |context, listener| {
                let counters = Duplex::default();
                let state = State {
                    counters: &counters,
                    finish_output_on_input: false,
                    hold_output_on_finish: false,
                };
                let failed = Cell::new(Ok(0));
                let reports = OwnedRpc::try_run(context, listener, Some((&state, &failed)))?;
                let snapshot = counters.snapshot();
                assert_eq!(failed.into_inner().expect("construction"), 1);
                reports.assert_empty();
                assert_eq!(snapshot.capability, 1);
                assert_eq!(snapshot.after_finish, 1);
                assert_eq!(snapshot.dropped, 1);
                assert!(snapshot.websocket_failures.is_empty(), "{snapshot:?}");
                Ok::<_, plain::Error>(())
            },
            |address| {
                let (mut wire, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                for round in 0..2 {
                    let (fields, body) = Peer::new(&mut wire, &mut client)
                        .try_rpc(UNARY, &[0; 5])
                        .expect("H2 reply");
                    assert!(
                        fields
                            .iter()
                            .any(|field| field.name == b":status" && field.value == b"200")
                    );
                    assert!(
                        fields
                            .iter()
                            .any(|field| field.name == b"grpc-status" && field.value == b"0")
                    );
                    assert_eq!(body.as_slice(), GRPC_REPLY);
                    if round == 0 {
                        for (path, suffix) in [
                            (
                                "/stream",
                                b"5\r\nalpha\r\n5\r\n-beta\r\n6\r\n-gamma\r\n0\r\n\r\n".as_slice(),
                            ),
                            ("/empty", b"\r\n\r\n0\r\n\r\n".as_slice()),
                        ] {
                            let response = address.try_get(path).expect("gated stream completes");
                            assert_eq!(response.status_line(), b"HTTP/1.1 200 OK");
                            assert!(response.ends_with(suffix));
                        }
                        let response = address.try_get("/wait").expect("H1 while H2 bank is full");
                        assert_eq!(response.status_line(), b"HTTP/1.1 200 OK");
                        assert!(response.ends_with(b"waited"));
                        assert_eq!(
                            address
                                .try_request(&[&[WEBSOCKET_OPENING, WEBSOCKET_FRAMES].concat()])
                                .expect("WebSocket while H2 bank is full"),
                            WEBSOCKET_REPLY
                        );
                        let mut rejected =
                            Peer::try_open(address, Duration::from_secs(3)).expect("second H2");
                        rejected.write_all(CLIENT).expect("second preface");
                        assert_eq!(rejected.read(&mut [0]).expect("late build closes"), 0);
                        let mut pending = Peer::try_open(address, Duration::from_secs(3))
                            .expect("unselected connection");
                        pending.write_all(b"PRI").expect("partial preface");
                        pending.shutdown(Shutdown::Write).expect("partial EOF");
                        assert_eq!(pending.read(&mut [0]).expect("no selected output"), 0);
                    }
                }
                wire.shutdown(Shutdown::Write).expect("H2 EOF");
                wire.read_to_end(&mut Vec::new()).expect("H2 retirement");
                let mut pending =
                    Peer::try_open(address, Duration::from_secs(3)).expect("prefix peer");
                pending.write_all(b"P").expect("partial preface");
                let (output, elapsed) = pending.try_to_close().expect("input deadline");
                assert!(output.is_empty());
                assert!(elapsed >= Duration::from_secs(1), "{elapsed:?}");
            },
            |result| result.expect("cleartext server"),
        )
        .expect("shared cleartext listener");
}

#[test]
fn selects_plain_protocols() {
    Pair::bind().expect("plain listener").check(
        |context, listener| {
            let reports = OwnedRpc::try_run(context, listener, None)?;
            reports.assert_empty();
            Ok::<_, plain::Error>(())
        },
        |address| {
            let response = address.try_get("/hello").expect("plain HTTP");
            assert_eq!(response.status_line(), b"HTTP/1.1 200 OK");
            assert!(response.ends_with(b"hello"));
            let tail = b"OST /missing HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
            let newline = b"OST /missing HTTP/1.1\r".len();
            for (prefix, ending, split, status) in [
                (b"P".as_slice(), b'\n', 1, 404),
                (b"P".as_slice(), b'\n', newline, 404),
                (b"P".as_slice(), b'X', newline, 400),
                (b"P".as_slice(), b'\r', newline, 400),
                (b"PRI * ".as_slice(), b'\n', newline, 400),
            ] {
                let mut socket = Peer::try_open(address, Duration::from_secs(3))
                    .expect("HTTP prefix peer");
                socket.set_read_timeout(Some(Duration::from_millis(100))).expect("prefix timeout");
                socket.write_all(prefix).expect("partial preface");
                assert!(matches!(
                    socket.read(&mut [0]),
                    Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                ));
                let mut suffix = *tail;
                suffix[newline] = ending;
                if prefix == b"P" {
                    socket.write_all(&suffix[..split]).expect("partial request line");
                    assert!(matches!(
                        socket.read(&mut [0]),
                        Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
                    ));
                }
                socket.set_read_timeout(Some(Duration::from_secs(3))).expect("response timeout");
                let rest = if prefix == b"P" { &suffix[split..] } else { &suffix };
                socket.write_all(rest).expect("request line and fields");
                let mut response = Vec::new();
                socket.read_to_end(&mut response).expect("closed prefix response");
                assert!(response.starts_with(format!("HTTP/1.1 {status} ").as_bytes()), "{response:?}");
                assert_eq!(response.windows(5).filter(|part| *part == b"HTTP/").count(), 1);
            }
            let (mut wire, mut client) = Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
            Peer::new(&mut wire, &mut client).try_settings().expect("H2 owner");
            let (fields, body) = Peer::new(&mut wire, &mut client)
                .try_rpc(UNARY, &[0; 5]).expect("H2 reply");
            assert!(fields.iter().any(|field| field.name == b":status" && field.value == b"200"));
            assert!(fields.iter().any(|field| field.name == b"grpc-status" && field.value == b"0"));
            assert_eq!(body.as_slice(), GRPC_REPLY);
            wire.shutdown(Shutdown::Write).expect("H2 EOF");
            wire.read_to_end(&mut Vec::new()).expect("H2 retirement");
        },
        |result| result.expect("cleartext server"),
    ).expect("plain cleartext listener");
}
