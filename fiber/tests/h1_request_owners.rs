pub mod common;

use std::{thread, time::Duration};

use common::{
    h1::retained::{Echo, EchoDispatch, NESTED},
    route::body::retained,
    route::chunked::{peer::Peer, wire::Request},
    server::{MAX_CONNECTIONS, Plan, Retained},
};

#[test]
fn pipeline_keeps_bytes() {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<retained::EchoDispatch>(
                plan,
                context,
                listener,
                MAX_CONNECTIONS,
            )
        },
        |bind| {
        let mut peer = Peer::try_open(bind, Duration::from_secs(3)).expect("connect");

        let req1 = b"GET http://origin.example/users/USER-REQ1/teams/TEAM-REQ1?q=kept HTTP/1.1\r\nHost: ignored.example\r\nx-echo-marker: MARKER-REQ1-VALUE\r\n\r\n";
        let req2 = b"GET /users/USER-REQ2/teams/TEAM-REQ2 HTTP/1.1\r\nHost: yyyyyyyyyyyyyyyyyyyyyyyy\r\nx-echo-marker: ZZZZZZZZZZZZZZZZZZZZZZZZ\r\n\r\n";
        let batch = [req1.as_slice(), req2.as_slice()].concat();
        peer.socket
            .write_all(&batch)
            .expect("connected test socket accepts both pipelined requests");

        for expected in [
            "team=TEAM-REQ1 user=USER-REQ1 marker=MARKER-REQ1-VALUE authority=origin.example",
            "team=TEAM-REQ2 user=USER-REQ2 marker=ZZZZZZZZZZZZZZZZZZZZZZZZ authority=yyyyyyyyyyyyyyyyyyyyyyyy",
        ] {
            peer.try_ok(expected.as_bytes()).expect("retained request parts");
        }
    }
    ).expect("retained server");
}

#[test]
fn retains_request_parts() {
    for split in [true, false] {
        let (pair, plan) = Plan::isolated().expect("isolated listener");
        pair.run(
            |context, listener| {
                Retained::default().serve::<EchoDispatch>(plan, context, listener, MAX_CONNECTIONS)
            },
            |bind| {
                let mut peer = Peer::try_open(bind, Duration::from_secs(3)).expect("connect");
                let requests = [
                    Echo::new("REQ1ID", "MARKER-ONE", "BODY-REQ1-AAAA"),
                    Echo::new("REQ2ID", "MARKER-TWO", "BODY-REQ2-BBBB"),
                ];
                let first = requests[0].wire();
                let rest = if split {
                    let end = first
                        .windows(4)
                        .position(|w| w == b"\r\n\r\n")
                        .expect("head")
                        + 4;
                    let (head, body) = first.split_at(end);
                    let (prefix, rest) = head.split_at(b"POST /echo/".len());
                    let (fields, ending) = rest.split_at(rest.len() - 2);
                    for part in [prefix, fields, ending] {
                        peer.socket.write_all(part).expect("write first head");
                        thread::sleep(Duration::from_millis(15));
                    }
                    body
                } else {
                    first.as_slice()
                };
                peer.socket.write_all(rest).expect("finish first request");
                thread::sleep(Duration::from_millis(15));
                peer.socket
                    .write_all(&requests[1].wire())
                    .expect("write second request");

                for request in requests {
                    let reply = peer.try_text().expect("HTTP response");
                    assert_eq!(reply, (200, request.expected()), "split head: {split}");
                }
            },
        )
        .expect("retained server");
    }
}

#[test]
fn body_transfer() {
    let raw: &[u8] = &[b'x'; 16 * 1024];
    let plain = br#"{"value":"owner-backed-json"}"#;
    let bytes = [(
        "/retained/id?q=query",
        "Host: x\r\nx-echo-marker: marker\r\n",
        raw,
        raw,
    )];
    let json = [
        (
            "/retained-json",
            "Host: x\r\n",
            plain.as_slice(),
            b"owner-backed-json".as_slice(),
        ),
        (
            "/retained-json/nested",
            "Host: x\r\n",
            NESTED,
            b"first-owner",
        ),
    ];
    for requests in [bytes.as_slice(), json.as_slice()] {
        let (pair, plan) = Plan::isolated().expect("isolated listener");
        pair.run(
            |context, listener| {
                Retained::default().serve::<EchoDispatch>(plan, context, listener, MAX_CONNECTIONS)
            },
            |bind| {
                let mut peer = Peer::try_open(bind, Duration::from_secs(3)).expect("connect");
                for &(path, fields, body, _) in requests {
                    let wire = Request::new(path).with_fields(fields, body);
                    peer.socket.write_all(&wire).expect("retained body");
                }
                for &(_, _, _, expected) in requests {
                    peer.try_ok(expected).expect("retained bytes");
                }
            },
        )
        .expect("retained server");
    }
}

#[test]
fn listener_admission() {
    const TASKS: usize = 1;
    const { assert!(TASKS < MAX_CONNECTIONS) };
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            Retained::default().serve::<EchoDispatch>(plan, context, listener, TASKS)
        },
        |bind| {
        let head = b"POST /retained/id?q=query HTTP/1.1\r\nHost: x\r\nx-echo-marker: marker\r\nContent-Length: 2\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n";
        let mut sockets = Vec::with_capacity(MAX_CONNECTIONS);
        for _ in 0..MAX_CONNECTIONS {
            let mut peer = Peer::try_open(bind, Duration::from_secs(3)).expect("connect");
            peer.socket.write_all(head).expect("write partial body");
            let (status, body) = peer.try_text().expect("HTTP response");
            assert_eq!(status, 100, "continuation was not admitted");
            assert!(body.is_empty());
            sockets.push(peer);
        }

        assert_eq!(sockets.len(), MAX_CONNECTIONS);
        for mut peer in sockets {
            peer.socket.write_all(b"xy").expect("finish body");
            let (status, body) = peer.try_text().expect("HTTP response");
            assert_eq!(status, 200, "continuation rejected before task admission");
            assert_eq!(body, "xy");
        }
    }
    ).expect("retained server");
}
