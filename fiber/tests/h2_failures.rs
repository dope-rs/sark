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
    Server::check(
        config,
        8,
        |peer| {
            for length in [LARGE_JSON_LEN + 1, LARGE_JSON_LEN - 1] {
                let length = length.to_string();
                let stream = peer
                    .client
                    .streams()
                    .headers()
                    .request(
                        Request::new(b"/large")
                            .try_length(length.as_bytes())
                            .expect("valid request fields"),
                        Boundary::More,
                    )
                    .expect("start mismatched streaming length");
                peer.try_send(stream, LARGE_JSON, Boundary::End)
                    .expect("H2 peer send");
                peer.try_flush().expect("H2 peer flush");
                assert_eq!(
                    peer.try_reset(stream).expect("H2 peer reset"),
                    ErrorCode::ProtocolError,
                );
            }

            let bad = peer
                .client
                .streams()
                .headers()
                .request(
                    Request::new(b"/large")
                        .try_length(b"1")
                        .expect("valid request fields"),
                    Boundary::More,
                )
                .expect("start malformed streaming body");
            peer.try_send(bad, b"x", Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            assert_eq!(
                peer.try_reset(bad).expect("H2 peer reset"),
                ErrorCode::ProtocolError,
            );

            let exact = LARGE_JSON_LEN.to_string();
            let next = peer
                .client
                .streams()
                .headers()
                .request(
                    Request::new(b"/large")
                        .try_length(exact.as_bytes())
                        .expect("valid request fields"),
                    Boundary::More,
                )
                .expect("start replacement streaming request");
            peer.try_send(next, LARGE_JSON, Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            let (_, response) = peer.try_response(next).expect("H2 peer response");
            assert_eq!(response, b"large");
        },
        |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
        |result| result.expect("H2 server"),
    )
    .expect("H2 streaming length and credit E2E")
    .expect("H2 peer connection");
}

#[test]
fn pre_fin_credit() {
    let mut config = CONFIG;
    config.max_request_body_chunks = 1;
    config.max_connection_body_chunks = 1;
    Server::check(
        config,
        8,
        |peer| {
            let streamed = Request::new(b"/large")
                .try_start(peer.client, Boundary::More)
                .expect("start streaming JSON request");
            peer.try_send(streamed, br#"{"value":"#, Boundary::More)
                .expect("H2 peer send");
            let progress = Request::new(b"/quick")
                .try_start(peer.client, Boundary::End)
                .expect("start progress probe");
            peer.try_flush().expect("H2 peer flush");
            let (_, response) = peer.try_response(progress).expect("H2 peer response");
            assert_eq!(response, b"quick");

            peer.try_send(streamed, b"1}", Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            let (_, response) = peer.try_response(streamed).expect("H2 peer response");
            assert_eq!(response, b"large");
        },
        |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
        |result| result.expect("H2 server"),
    )
    .expect("H2 pre-FIN chunk-credit E2E")
    .expect("H2 peer connection");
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
                        .try_run(context, listener, mode::Disabled, |native| {
                            assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}")
                        })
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
                        .status()
                        .streams()
                        .get(first)
                        .expect("active blocked stream");
                    peer.client
                        .streams()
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
    Server::check(
        CONFIG,
        3,
        |peer| {
            let first = Request::new(b"/blocked")
                .try_start(peer.client, Boundary::End)
                .expect("start first route task");
            let second = Request::new(b"/blocked")
                .try_start(peer.client, Boundary::End)
                .expect("start second route task");
            let rejected = Request::new(b"/blocked")
                .try_start(peer.client, Boundary::End)
                .expect("start route-capacity probe");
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

            let streams = peer.client.status().streams();
            let (first, _) = streams.get(first).expect("active first route stream");
            let (second, _) = streams.get(second).expect("active second route stream");
            peer.client
                .streams()
                .try_cancel(first, ErrorCode::Cancel)
                .expect("cancel first route task");
            peer.client
                .streams()
                .try_cancel(second, ErrorCode::Cancel)
                .expect("cancel second route task");
            peer.try_flush().expect("H2 peer flush");
        },
        |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
        |result| result.expect("H2 server"),
    )
    .expect("H2 transactional admission runtime")
    .expect("H2 peer connection");
}

#[test]
fn reset_body_credit() {
    let mut config = CONFIG;
    config.max_connection_body_bytes = br#"{"value":1}"#.len();
    config.max_request_body_chunks = 1;
    config.max_connection_body_chunks = 1;
    Server::check(
        config,
        1,
        |peer| {
            let stale = Request::new(b"/large")
                .try_start(peer.client, Boundary::More)
                .expect("start abandoned streaming request");
            peer.try_send(stale, br#"{"value":"#, Boundary::More)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");

            let (stale, _) = peer
                .client
                .status()
                .streams()
                .get(stale)
                .expect("active pending stream");
            peer.client
                .streams()
                .try_cancel(stale, ErrorCode::Cancel)
                .expect("reset pending builder");
            let next = Request::new(b"/large")
                .try_start(peer.client, Boundary::More)
                .expect("start replacement streaming request");
            peer.try_send(next, br#"{"value":1}"#, Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            let (_, response) = peer.try_response(next).expect("H2 peer response");
            assert_eq!(response, b"large");
        },
        |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
        |result| result.expect("H2 server"),
    )
    .expect("H2 pending reset runtime")
    .expect("H2 peer connection");
}
