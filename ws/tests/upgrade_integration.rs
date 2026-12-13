pub mod common;

use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener},
};

use common::{
    app::Upgrade,
    client::{Goal, Probe},
    upgrade::client::Exchange,
};
use dope::{core::dope_sys::thread, runtime::process};
use dope_test::reclaim;
use sark_http::h1::{
    framing,
    head::{Boundary, ParseError},
};
use sark_ws::client::{CloseReason, Config, Fault};

#[test]
fn opening_progress() {
    const PARTIAL: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: web";
    const FRAME: &[u8] = b"\x81\x04po";
    for case in [
        Exchange::OpenTail,
        Exchange::FrameTail,
        Exchange::Framing,
        Exchange::Interim,
        Exchange::BadAccept,
        Exchange::BadField,
        Exchange::TooMany,
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
        let address = listener.local_addr().expect("peer address");
        let peer = move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            let upgrade = Upgrade::new(&stream);
            let mut head = upgrade.try_head().expect("request head");
            match case {
                Exchange::FrameTail | Exchange::OpenTail => {
                    let tail = if matches!(case, Exchange::FrameTail) {
                        upgrade.try_respond(&head).expect("upgrade");
                        FRAME
                    } else {
                        PARTIAL
                    };
                    stream.write_all(tail).expect("partial input");
                    stream.shutdown(Shutdown::Write).expect("peer EOF");
                }
                Exchange::Framing => stream
                    .write_all(b"HTTP/1.1 101 Switching Protocols\r\nContent-Length: 0\r\n\r\n")
                    .expect("forbidden framing"),
                Exchange::Interim | Exchange::BadField => {
                    let accept = Upgrade::try_key(&head).expect("opening accept");
                    head.clear();
                    let early = matches!(case, Exchange::Interim);
                    if early {
                        stream
                            .write_all(b"HTTP/1.1 103 Early Hints\r\nSec-WebSocket-Accept: ignored\r\n")
                            .expect("partial 103");
                        stream.write_all(b"\r\nHTTP/1.1 100 Continue\r\n\r\n").expect("interim heads");
                        head.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c/1, websocket\r\nUpgrade: custom/2\r\nConnection: Upgrade\r\n");
                    } else {
                        head.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Nul: safe\0shadow\r\n");
                    }
                    head.extend_from_slice(b"Sec-WebSocket-Accept: ");
                    head.extend_from_slice(&accept);
                    head.extend_from_slice(b"\r\n\r\n");
                    if early {
                        head.extend_from_slice(b"\x81\x04pong");
                    }
                    stream.write_all(&head).expect("opening response");
                }
                Exchange::BadAccept => stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: A3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n\x81\x04pong").expect("wrong accept"),
                Exchange::TooMany => {
                    let hints = b"HTTP/1.1 103 Early Hints\r\n\r\n";
                    stream.write_all(&hints.repeat(16 * 1024 / hints.len() + 1)).expect("interim limit");
                    assert_eq!(stream.read(&mut [0; 1]).expect("rejected opening"), 0);
                    return;
                }
            }
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        };
        let mut retired = reclaim::Events::default();
        thread::Join::scope(peer, process::STACK, |join| {
            let (host, path, goal) = match case {
                Exchange::Interim => ("127.0.0.1", "/ws", Goal::Message),
                Exchange::BadField | Exchange::BadAccept => ("127.0.0.1", "/ws", Goal::Close),
                _ => ("localhost", "/", Goal::Close),
            };
            let seen = Probe::new(address, Config::new(host, path).expect("endpoint"))
                .run(goal, &mut retired)
                .expect("client");
            assert_eq!(
                seen.is_open(),
                matches!(case, Exchange::Interim | Exchange::FrameTail)
            );
            match (case, seen.close()) {
                (Exchange::Interim, _) => assert_eq!(seen.reply(), Some("pong")),
                (Exchange::BadAccept, Some(CloseReason::Protocol)) => {
                    assert_eq!(seen.reply(), None)
                }
                (Exchange::OpenTail, Some(CloseReason::Decode(Fault::OpenTail { actual }))) => {
                    assert_eq!(*actual, PARTIAL.len());
                }
                (Exchange::FrameTail, Some(CloseReason::Decode(Fault::FrameTail { actual }))) => {
                    assert_eq!(*actual, FRAME.len());
                }
                (Exchange::BadField, Some(CloseReason::Decode(Fault::Head(_)))) => {}
                (
                    Exchange::Framing,
                    Some(CloseReason::Decode(Fault::Framing(
                        framing::Error::ForbiddenResponseFraming,
                    ))),
                ) => {}
                (
                    Exchange::TooMany,
                    Some(CloseReason::Decode(Fault::Head(ParseError::Boundary(
                        Boundary::TooLarge { .. },
                    )))),
                ) => {}
                _ => panic!("unexpected opening outcome for {case:?}"),
            }
            join.finish()
        })
        .expect("opening peer");
        retired.assert_stops();
    }
}
