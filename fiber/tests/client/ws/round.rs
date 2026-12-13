use crate::common::Probe as _;

use std::{
    io::{self, Write},
    net::TcpListener,
    str,
    time::Duration,
};

use crate::common::support::ws::{
    TERMINAL,
    app::{
        self,
        borrowed::{Borrowed, Event},
        closing::Closing,
        saturate::{FRAGMENTS, FRAME_PAYLOAD, SATURATING_PAYLOAD, Saturating},
    },
    client::{Failure, Goal, Probe, topology},
    peer::Peer as _,
};
use dope::{
    core::{dope_sys::thread, driver::settings},
    runtime::process,
};
use dope_fiber::session::Drive as _;
use dope_test::{
    harness::{
        observe::Trace,
        signals::{LocalGate, Progress as _},
    },
    reclaim, turn,
};
use sark_fiber::exec::Task;
use sark_ws::{client, client::mode};

#[test]
fn retains_terminal_cause() -> Result<(), Failure> {
    for (wire, expected) in TERMINAL {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
        let address = listener.local_addr().expect("peer address");
        let peer = move || {
            let (mut stream, _) = listener.accept().expect("accept client");
            app::Upgrade::new(&stream).try_open().expect("upgrade");
            stream.write_all(wire).expect("malformed frame");
            io::copy(&mut stream, &mut io::sink()).expect("client terminates");
        };
        thread::Join::scope(peer, process::STACK, |_| {
            let mut retired = reclaim::Events(Vec::new());
            let seen = Probe::new(
                address,
                client::Config::new("localhost", "/").expect("configuration"),
            )
            .run(Goal::Close, &mut retired)?;
            assert!(seen.is_open());
            assert!(matches!(
                seen.close(),
                Some(client::CloseReason::Decode(client::Fault::Frame(actual)))
                    if *actual == expected
            ));
            retired.assert_stops();
            Ok::<_, Failure>(())
        })
        .expect("peer")?;
    }
    Ok(())
}

#[test]
fn outbound_retains_layout() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind peer");
    let address = listener.local_addr().expect("peer address");
    let peer = move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        app::Upgrade::new(&stream).try_open().expect("upgrade");
        let mut frames = Vec::new();
        for (index, payload) in FRAGMENTS.chunks(126).enumerate() {
            let (fin, opcode, actual) = stream.try_client(&mut frames).expect("client frame");
            assert_eq!((fin, opcode), (index == 2, if index == 0 { 2 } else { 0 }));
            assert_eq!(actual, payload);
        }
        assert_eq!(
            stream.try_client(&mut frames).expect("client frame"),
            (true, 2, Vec::new())
        );
        stream.write_all(b"\x88\x00").expect("close peer");
        assert_eq!(
            stream.try_client(&mut frames).expect("client frame"),
            (true, 8, Vec::new())
        );
    };
    thread::Join::scope(peer, process::STACK, |_| {
        let sink = Closing::default();
        let mut retired = reclaim::Events::default();
        let config = client::Config::new("localhost", "/")
            .expect("configuration")
            .message(FRAGMENTS.len() * 2)
            .outbound(126);
        topology::Plan::new(address, config, 1, 1)
            .enter::<_, mode::Egress, _>(
                &sink,
                |app| {
                    let handle = app.root_client();
                    turn::TEST
                        .try_run(app, Task(handle.wait_active()))
                        .expect("WebSocket operation")
                        .as_ref()
                        .map_err(|cause| cause.cause())
                        .expect("WebSocket wait");
                    let driver = handle.try_driver().expect("first egress driver");
                    let alias = handle;
                    assert!(matches!(alias.try_driver(), Err(client::send::Claimed)));
                    drop(driver);
                    drop(alias.try_driver().expect("released egress driver"));
                    for data in [FRAGMENTS.as_slice(), &[]] {
                        app.drive((), Task(handle.send_binary(data)))
                            .expect("send driver")
                            .expect("WebSocket operation");
                    }
                    turn::TEST
                        .try_wait(app, &sink.closed.handle(), 1)
                        .expect("close driver");
                },
                &mut retired,
            )
            .expect("WebSocket operation");
        assert_eq!(sink.messages.handle().hits(), 0);
        retired.assert_stops();
    })
    .expect("peer");
}

#[test]
fn controls_wait_capacity() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let bound = TcpListener::bind("127.0.0.1:0").expect("bind raw WebSocket peer");
        let addr = bound.local_addr().expect("raw peer address");
        let peer = move || {
            let (mut stream, _) = bound.accept().expect("accept WebSocket client");
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("read timeout");
            let (mut buf, end) = app::Upgrade::new(&stream)
                .try_request()
                .expect("read client handshake");
            let accept = app::Upgrade::try_key(&buf[..end]).expect("client WebSocket key");
            buf.drain(..end);
            let head = format!(
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                str::from_utf8(&accept).expect("ASCII accept")
            )
            .into_bytes();
            stream.write_all(&head).expect("write handshake");
            let close = b"\x03\xe8bye";
            stream
                .write_all(b"\x89\x06causal\x88\x05\x03\xe8bye")
                .expect("write ping and close");
            for kind in [(false, 0x2), (true, 0x0)] {
                let (fin, opcode, data) = stream.try_client(&mut buf).expect("client frame");
                assert_eq!((fin, opcode), kind);
                assert_eq!(data.len(), FRAME_PAYLOAD);
                assert!(data.iter().all(|byte| *byte == 0x5a));
            }
            assert_eq!(
                stream.try_client(&mut buf).expect("client frame"),
                (true, 0xa, b"causal".to_vec())
            );

            assert_eq!(
                stream.try_client(&mut buf).expect("client frame"),
                (true, 0x8, close.to_vec())
            );
        };

        thread::Join::scope(peer, process::STACK, |_| {
            let sink = Saturating::default();
            let config = client::Config::new("localhost", "/")
                .expect("configuration")
                .message(SATURATING_PAYLOAD)
                .outbound(FRAME_PAYLOAD);
            topology::Plan::new(addr, config, 1, 1)
                .with_backoff((Duration::from_millis(10), Duration::from_millis(100)))
                .enter::<_, mode::Egress, _>(
                    &sink,
                    |app| {
                        for signal in [sink.ping.handle(), sink.close.handle()] {
                            turn::TEST
                                .try_wait(app, &signal, 1)
                                .expect("reply deadline");
                        }
                        assert_eq!(sink.ping.handle().hits(), 1);
                        assert_eq!(sink.close.handle().hits(), 1);
                    },
                    &mut retired,
                )
                .expect("WebSocket operation");

            assert!(matches!(
                sink.reason.values().expect("close observations").as_ref(),
                [client::Closed {
                    reason: client::CloseReason::RemoteClose {
                        code: Some(1000),
                        reason,
                    },
                    transmit: None,
                }] if reason == "bye"
            ));
        })
        .expect("raw WebSocket peer");
    };
    retired.assert_stops();
}

#[test]
fn borrowed_handler_retires() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind borrowed peer");
    let address = listener.local_addr().expect("borrowed peer address");
    let peer = move || {
        let (mut stream, _) = listener.accept().expect("accept borrowed client");
        app::Upgrade::new(&stream).try_open().expect("upgrade");
        stream
            .write_all(b"\x8a\x04loan\x88\x02\x03\xe8")
            .expect("send borrowed events");
        io::copy(&mut stream, &mut io::sink()).expect("borrowed client terminates");
    };

    thread::Join::scope(peer, process::STACK, |_| {
        let events = Trace::new();
        let closed = LocalGate::new();
        let closed = closed.handle();
        let mut retired = reclaim::Events(Vec::new());
        let config = client::Config::new("localhost", "/");
        let config = config.expect("WebSocket configuration");
        let config = config.frame(4);
        topology::Plan::new(address, config, 1, 1)
            .with_receive(settings::Receive::fixed::<1024, { 64 * 1024 }>())
            .enter::<_, mode::Egress, _>(
                Borrowed {
                    events: &events,
                    closed,
                },
                |app| {
                    turn::TEST
                        .try_wait(app, &closed, 1)
                        .expect("borrowed close driver");
                },
                &mut retired,
            )
            .expect("WebSocket operation");

        assert!(matches!(
            events.values().expect("borrowed observations").as_ref(),
            [Event::Opened, Event::Message(true), Event::Closed(client::Closed { reason: client::CloseReason::RemoteClose { code: Some(1000), reason }, transmit: None }), Event::Dropped] if reason.is_empty()
        ));
        retired.assert_stops();
    })
    .expect("borrowed peer");
}
