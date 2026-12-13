use crate::common::Probe as _;
use dope::{core::dope_sys::thread, runtime::process};
use dope_test::turn;
use std::{
    cell,
    io::{Read, Write},
    net::TcpListener,
};

use common::{
    app::{self, meter::Meter},
    client::{Failure, Goal, Probe, topology},
    peer::Peer as _,
};
use dope_test::{alloc::Tracker, reclaim};
use sark_ws::{
    client,
    client::{headers, mode},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn opening_has_one_owner() {
    let mut retired = reclaim::Events(Vec::new());
    {
        let sock = TcpListener::bind("127.0.0.1:0").expect("bind allocation probe");
        let addr = sock.local_addr().expect("allocation probe address");
        let (proof, len) = thread::Join::scope(
            move || {
                let (mut stream, _) = sock.accept().expect("accept allocation probe");
                let req = app::Upgrade::new(&stream).try_open().expect("upgrade");
                while stream.read(&mut [0; 64]).expect("client close") != 0 {}
                req.len()
            },
            process::STACK,
            |join| {
                let usage = {
                    let proof = cell::Cell::new(None);
                    let auth = headers::Field::new("Authorization", String::from("Bearer token"))
                        .expect("valid borrowed authorization field");
                    let config =
                        client::Config::new("127.0.0.1", "/ws").expect("WebSocket configuration");
                    let opened = topology::Plan::new(addr, config, 1, 16)
                        .enter::<_, mode::Observe, _>(
                            Meter {
                                proof: &proof,
                                auth,
                            },
                            |app| {
                                let handle = app.root_client();
                                turn::TEST
                                    .try_run(app, handle.wait_active())?
                                    .as_ref()
                                    .map_err(|cause| cause.cause())
                                    .expect("WebSocket wait");
                                Ok::<_, turn::Run>(())
                            },
                            &mut retired,
                        );
                    opened
                        .as_ref()
                        .expect("WebSocket operation")
                        .as_ref()
                        .expect("WebSocket operation");
                    proof.take().expect("handshake allocation proof")
                };
                (usage, join.finish())
            },
        )
        .expect("allocation probe server");

        assert_eq!(proof.count, 1);
        assert_eq!(proof.len, len);
        assert!(proof.opened);
        assert_eq!(proof.messages, [0; 4]);
        assert!(proof.close.is_some());
    };
    retired.assert_stops();
}

#[test]
fn codec_round_trip() -> Result<(), Failure> {
    let sock = TcpListener::bind("127.0.0.1:0").expect("bind peer");
    let addr = sock.local_addr().expect("peer address");
    thread::Join::scope(
        move || {
            let (mut stream, _) = sock.accept().expect("accept client");
            app::Upgrade::new(&stream).try_open().expect("upgrade");
            let mut buf = Vec::new();
            let (fin, opcode, data) = stream.try_client(&mut buf).expect("client message");
            assert_eq!(
                (fin, opcode, data.as_slice()),
                (true, 1, b"ping".as_slice())
            );
            stream.write_all(b"\x81\x04pong").expect("reply");
            while stream.read(&mut [0; 64]).expect("client close") != 0 {}
        },
        process::STACK,
        |join| {
            let mut retired = reclaim::Events(Vec::new());
            let config = client::Config::new("127.0.0.1", "/ws").expect("WebSocket configuration");
            let seen = Probe::new(addr, config).run(Goal::Echo("ping"), &mut retired)?;
            assert_eq!(seen.reply(), Some("pong"));
            retired.assert_stops();
            join.finish();
            Ok::<_, Failure>(())
        },
    )
    .expect("scripted peer")
}
