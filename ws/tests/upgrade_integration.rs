use common::client::Goal;
use dope::core::platform::thread;
use dope::runtime::process;
use dope_test::reclaim;
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener},
};

use common::{app, client::Probe};
use dope::core::dope_sys::io::reactor::event::Reclaimed;
use sark_ws::client;

pub mod common;

#[test]
fn eof_retains_phase() {
    for (opened, tail) in [
        (false, b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: web".as_slice()),
        (true, b"\x81\x04po".as_slice()),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
        let address = listener.local_addr().expect("peer address");
        thread::Join::scope(
            move || {
                let (mut stream, _) = listener.accept().expect("accept client");
                let request = app::Upgrade::new(&stream).try_head().expect("request head");
                if opened {
                    let accept = app::Head::new(&request).try_accept().expect("upgrade key");
                    app::Upgrade::new(&stream)
                        .try_respond(&accept)
                        .expect("upgrade response");
                }
                stream.write_all(tail).expect("partial input");
                stream.shutdown(Shutdown::Write).expect("peer EOF");
                while stream.read(&mut [0; 64]).expect("client close") != 0 {}
            },
            process::STACK,
            |join| {
                let mut retired = reclaim::Events(Vec::new());
                let seen = Probe::new(
                    address,
                    client::Config::new("localhost", "/").expect("endpoint"),
                )
                .run(Goal::Close, &mut retired, |native| {
                    native
                        .expect("native WebSocket runtime")
                        .expect("WebSocket connector")
                        .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause()))
                })
                .expect("client execution");
                assert_eq!(seen.is_open(), opened);
                assert!(matches!(
                    (opened, seen.close()),
                    (false, Some(client::CloseReason::Decode(client::Fault::OpenTail { actual })))
                        | (true, Some(client::CloseReason::Decode(client::Fault::FrameTail { actual })))
                        if *actual == tail.len()
                ));
                assert!(retired.0.iter().all(|event| matches!(event, Reclaimed::Shutdown)));
                join.finish()
            },
        )
        .expect("partial EOF peer");
    }
}

#[test]
fn framing_blocks_open() {
    use sark_http::h1::framing;

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
    let address = listener.local_addr().expect("peer address");
    thread::Join::scope(
        move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            app::Upgrade::new(&stream).try_head().expect("request head");
            stream
                .write_all(b"HTTP/1.1 101 Switching Protocols\r\nContent-Length: 0\r\n\r\n")
                .expect("forbidden upgrade framing");
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        },
        process::STACK,
        |join| {
            let mut retired = reclaim::Events(Vec::new());
            let seen = Probe::new(
                address,
                client::Config::new("localhost", "/").expect("endpoint"),
            )
            .run(Goal::Close, &mut retired, |native| {
                native
                    .expect("native WebSocket runtime")
                    .expect("WebSocket connector")
                    .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause()))
            })
            .expect("client execution");
            assert!(!seen.is_open());
            assert!(matches!(
                seen.close(),
                Some(client::CloseReason::Decode(client::Fault::Framing(
                    framing::Error::ForbiddenResponseFraming
                )))
            ));
            assert!(retired.0.iter().all(|event| matches!(event, Reclaimed::Shutdown)));
            join.finish()
        },
    )
    .expect("framing peer");
}

#[test]
fn interim_upgrade() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let sock = TcpListener::bind("127.0.0.1:0").expect("bind coalesced response probe");
        let addr = sock.local_addr().expect("coalesced response address");
        thread::Join::scope(move || {
            let (mut stream, _) = sock.accept().expect("accept coalesced response probe");
            let req = app::Upgrade::new(&stream).try_head().expect("request head");
            let accept = app::Head::new(&req).try_accept().expect("opening accept");
            stream
                .write_all(b"HTTP/1.1 103 Early Hints\r\nSec-WebSocket-Accept: ignored\r\n")
                .expect("partial informational head");
            stream
                .write_all(b"\r\nHTTP/1.1 100 Continue\r\n\r\n")
                .expect("interim response sequence");
            let mut head = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c/1, websocket\r\nUpgrade: custom/2\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ".to_vec();
            head.extend_from_slice(&accept);
            head.extend_from_slice(b"\r\n\r\n\x81\x04pong");
            stream
                .write_all(&head)
                .expect("write response and first frame atomically");
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        }, process::STACK, |join| {
            let result = (|| {
            let config = client::Config::new("127.0.0.1", "/ws");
            let config = config.expect("endpoint");
            let seen = Probe::new(addr, config).run(
                Goal::Message,
                &mut retired,
                |native| native.expect("native WebSocket runtime")
                    .expect("WebSocket connector")
                    .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause())),
            ).expect("client execution");
            assert!(seen.is_open());
            assert_eq!(seen.reply(), Some("pong"));
        })();
            (result, join.finish())
        })
        .expect("coalesced response probe");
    };
    let retired = retired.0;
    assert!(
        retired
            .iter()
            .all(|event| matches!(event, Reclaimed::Shutdown)),
        "unexpected reports WebSocket client completion: {retired:?}"
    );
}

#[test]
fn bad_accept_blocks_frame() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let sock = TcpListener::bind("127.0.0.1:0").expect("bind wrong accept probe");
        let addr = sock.local_addr().expect("wrong accept address");
        thread::Join::scope(move || {
            let (mut stream, _) = sock.accept().expect("accept wrong response probe");
            app::Upgrade::new(&stream).try_head().expect("request head");
            stream
            .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: A3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n\x81\x04pong")
            .expect("write wrong response and frame atomically");
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        }, process::STACK, |join| {
            let result = (|| {
            let config = client::Config::new("127.0.0.1", "/ws");
            let config = config.expect("endpoint");
            let seen = Probe::new(addr, config).run(
                Goal::Close,
                &mut retired,
                |native| native.expect("native WebSocket runtime")
                    .expect("WebSocket connector")
                    .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause())),
            ).expect("client execution");
            assert!(!seen.is_open());
            assert_eq!(seen.reply(), None);
            assert!(matches!(seen.close(), Some(client::CloseReason::Protocol)));
        })();
            (result, join.finish())
        })
        .expect("wrong accept response probe");
    };
    let retired = retired.0;
    assert!(
        retired
            .iter()
            .all(|event| matches!(event, Reclaimed::Shutdown)),
        "unexpected reports WebSocket client completion: {retired:?}"
    );
}

#[test]
fn bad_field_blocks_open() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let sock = TcpListener::bind("127.0.0.1:0").expect("bind malformed response probe");
        let addr = sock.local_addr().expect("malformed response address");
        thread::Join::scope(move || {
            let (mut stream, _) = sock.accept().expect("accept malformed response probe");
            let req = app::Upgrade::new(&stream).try_head().expect("request head");
            let accept = app::Head::new(&req).try_accept().expect("opening accept");
            stream
            .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Nul: safe\0shadow\r\nSec-WebSocket-Accept: ")
            .expect("write malformed response");
            stream.write_all(&accept).expect("write response accept");
            stream
                .write_all(b"\r\n\r\n")
                .expect("finish malformed response");
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        }, process::STACK, |join| {
            let result = (|| {
            let config = client::Config::new("127.0.0.1", "/ws");
            let config = config.expect("endpoint");
            let seen = Probe::new(addr, config).run(
                Goal::Close,
                &mut retired,
                |native| native.expect("native WebSocket runtime")
                    .expect("WebSocket connector")
                    .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause())),
            ).expect("client execution");
            assert!(matches!(
                seen.close(),
                Some(client::CloseReason::Decode(client::Fault::Head(_)))
            ));
        })();
            (result, join.finish())
        })
        .expect("malformed response probe");
    };
    let retired = retired.0;
    assert!(
        retired
            .iter()
            .all(|event| matches!(event, Reclaimed::Shutdown)),
        "unexpected reports WebSocket client completion: {retired:?}"
    );
}

#[test]
fn interim_cumulative_limit() {
    use sark_http::h1::head::{Boundary, ParseError};

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind interim peer");
    let addr = listener.local_addr().expect("interim address");
    thread::Join::scope(
        move || {
            let (mut stream, _) = listener.accept().expect("accept interim client");
            app::Upgrade::new(&stream).try_head().expect("request head");
            let head = b"HTTP/1.1 103 Early Hints\r\n\r\n";
            stream
                .write_all(&head.repeat(16 * 1024 / head.len() + 1))
                .expect("interim heads");
            assert_eq!(stream.read(&mut [0; 1]).expect("rejected opening"), 0);
        },
        process::STACK,
        |join| {
            let result = (|| {
                let mut retired = reclaim::Events(Vec::new());
                let seen = Probe::new(
                    addr,
                    client::Config::new("localhost", "/").expect("endpoint"),
                )
                .run(Goal::Close, &mut retired, |native| {
                    native
                        .expect("native WebSocket runtime")
                        .expect("WebSocket connector")
                        .unwrap_or_else(|error| panic!("WebSocket session: {:?}", error.cause()))
                })
                .expect("client execution");
                assert!(matches!(
                    seen.close(),
                    Some(client::CloseReason::Decode(client::Fault::Head(
                        ParseError::Boundary(Boundary::TooLarge { .. })
                    )))
                ));
                assert!(!seen.is_open());
                assert!(retired.0.iter().all(|event| matches!(event, Reclaimed::Shutdown)));
            })();
            (result, join.finish())
        },
    )
    .expect("interim peer");
}
