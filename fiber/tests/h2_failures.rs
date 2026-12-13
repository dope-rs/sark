pub mod common;

use std::{io::Read as _, time::Duration};

use common::h2::{
    apps::{LARGE_JSON, LARGE_JSON_LEN},
    facts::*,
    peer::Peer,
    server::{CONFIG, Request, Server},
};

use dope_test::harness::server::Pair;
use sark_core::{life::mode, manifold::stream::Boundary};
use sark_h2::frame::numbers::ErrorCode;

#[test]
fn length_credit() {
    let mut config = CONFIG;
    config.max_request_body_bytes = LARGE_JSON_LEN + 1;
    config.max_connection_body_bytes = LARGE_JSON_LEN;
    Server::check(config, 8, |peer| {
        for (length, payload, valid) in [
            (LARGE_JSON_LEN + 1, LARGE_JSON.as_slice(), false),
            (LARGE_JSON_LEN - 1, LARGE_JSON, false),
            (1, b"x".as_slice(), false),
            (LARGE_JSON_LEN, LARGE_JSON, true),
        ] {
            let length = length.to_string();
            let fields = Request::new(b"/large")
                .try_length(length.as_bytes())
                .expect("length");
            let stream = peer
                .client
                .egress()
                .request(fields, Boundary::More)
                .expect("stream");
            peer.try_send(stream, payload, Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            if valid {
                assert_eq!(peer.try_response(stream).expect("replacement").1, b"large");
            } else {
                assert_eq!(
                    peer.try_reset(stream).expect("reset"),
                    ErrorCode::ProtocolError
                );
            }
        }
    })
    .expect("H2 streaming length and credit E2E")
    .expect("H2 peer connection");
}

#[test]
fn body_credit() {
    const BODY: &[u8] = br#"{"value":1}"#;
    for reset in [false, true] {
        let mut config = CONFIG;
        config.max_request_body_chunks = 1;
        config.max_connection_body_chunks = 1;
        if reset {
            config.max_connection_body_bytes = BODY.len();
        }
        Server::check(config, if reset { 1 } else { 8 }, |peer| {
            let large = Request::new(b"/large");
            let stream = large
                .try_start(peer.client, Boundary::More)
                .expect("JSON stream");
            peer.try_send(stream, br#"{"value":"#, Boundary::More)
                .expect("prefix");
            let (next, tail) = if reset {
                peer.try_flush().expect("submit prefix");
                let (key, _) = peer
                    .client
                    .state()
                    .streams()
                    .get(stream)
                    .expect("pending stream");
                peer.client
                    .egress()
                    .try_cancel(key, ErrorCode::Cancel)
                    .expect("reset builder");
                let next = Request::new(b"/large")
                    .try_start(peer.client, Boundary::More)
                    .expect("replacement");
                (next, BODY)
            } else {
                let quick = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("progress probe");
                peer.try_flush().expect("submit probe");
                assert_eq!(peer.try_response(quick).expect("sibling").1, b"quick");
                (stream, b"1}".as_slice())
            };
            peer.try_send(next, tail, Boundary::End)
                .expect("complete input");
            peer.try_flush().expect("flush");
            assert_eq!(peer.try_response(next).expect("response").1, b"large");
        })
        .expect("H2 body credit")
        .expect("H2 peer connection");
    }
}

#[test]
fn reset_reuses_slot() {
    for streamed in [false, true] {
        let harness = Pair::bind().expect("H2 harness");
        let config = CONFIG;
        harness
            .check(
                move |context, listener| {
                    let server = Server::new(config, 1, State::default());
                    server
                        .try_run(context, listener, mode::Disabled(()))
                        .inspect(|()| {
                            if streamed {
                                assert!(server.state.stream.polls.get() >= 2);
                                assert_eq!(server.state.stream.drops.get(), 1);
                                assert!(!server.state.stream.moved.get());
                            }
                        })
                },
                |address| {
                    let (mut socket, mut client) =
                        Peer::try_connect(address, Duration::from_secs(3))
                            .expect("H2 peer connection");
                    let mut peer = Peer::new(&mut socket, &mut client);
                    let first = Request::new(if streamed { b"/stream" } else { b"/blocked" })
                        .try_start(peer.client, Boundary::End)
                        .expect("start first blocked task");
                    if streamed {
                        use sark_h2::conn::event::Event;
                        peer.try_flush().expect("stream request");
                        let mut received = Vec::new();
                        let mut input = [0; 4096];
                        while received.is_empty() {
                            let count = peer.socket.read(&mut input).expect("first stream chunk");
                            assert_ne!(count, 0);
                            let _ = peer
                                .client
                                .ingress()
                                .ingest(&input[..count])
                                .expect("ingress");
                            while let Some(event) =
                                Peer::try_event(&mut *peer.client).expect("decode input")
                            {
                                if let Event::Data {
                                    stream_id: id,
                                    data,
                                    boundary,
                                } = event
                                {
                                    assert_eq!(id, first);
                                    assert_eq!(boundary, Boundary::More);
                                    for part in data.chunks() {
                                        received.extend_from_slice(part);
                                    }
                                }
                            }
                            peer.try_flush().expect("control");
                        }
                        assert_eq!(received, b"held");
                    }
                    let full = Request::new(b"/blocked")
                        .try_start(peer.client, Boundary::End)
                        .expect("start saturated task");
                    peer.try_flush().expect("H2 peer flush");
                    assert_eq!(
                        peer.try_reset(full).expect("H2 peer reset"),
                        ErrorCode::RefusedStream,
                    );

                    let (first, _) = peer
                        .client
                        .state()
                        .streams()
                        .get(first)
                        .expect("active blocked stream");
                    peer.client
                        .egress()
                        .try_cancel(first, ErrorCode::Cancel)
                        .expect("cancel exact blocked task");
                    let next = Request::new(b"/quick")
                        .try_start(peer.client, Boundary::End)
                        .expect("reuse task slot");
                    peer.try_flush().expect("H2 peer flush");
                    let (_, response) = peer.try_response(next).expect("H2 peer response");
                    assert_eq!(response, b"quick");
                },
                |result| result.expect("H2 server"),
            )
            .expect("H2 exact cancellation runtime");
    }
}

#[test]
fn route_rollback() {
    Server::check(CONFIG, 3, |peer| {
        let [first, second, rejected] = [(); 3].map(|()| {
            Request::new(b"/blocked")
                .try_start(peer.client, Boundary::End)
                .expect("blocked task")
        });
        peer.try_flush().expect("H2 peer flush");
        assert_eq!(
            peer.try_reset(rejected).expect("H2 peer reset"),
            ErrorCode::RefusedStream,
        );

        let next = Request::new(b"/quick")
            .try_start(peer.client, Boundary::End)
            .expect("reuse rolled-back H2 book slot");
        peer.try_flush().expect("H2 peer flush");
        let (_, response) = peer.try_response(next).expect("H2 peer response");
        assert_eq!(response, b"quick");

        for id in [first, second] {
            let (key, _) = peer
                .client
                .state()
                .streams()
                .get(id)
                .expect("active stream");
            peer.client
                .egress()
                .try_cancel(key, ErrorCode::Cancel)
                .expect("cancel route task");
        }
        peer.try_flush().expect("H2 peer flush");
    })
    .expect("H2 transactional admission runtime")
    .expect("H2 peer connection");
}
