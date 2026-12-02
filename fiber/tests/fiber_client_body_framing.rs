use common::client::{
    config::{Config as _, FLAVORS},
    response::framing::{self, BODY, CHUNK, CHUNKS, SEGMENT},
    runtime::peer,
};
use dope_test::harness::peer::AcceptScript;
use o3::buffer::raw::Chunks as _;
pub mod common;

use common::client::runtime::cases::{Flavor, events, request::Request};
use sark_client::config::Config;

#[test]
fn decodes_body() {
    peer::with_wire(&["/chunked"], framing::CHUNKED, |addr| {
        Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/chunked",
        )
        .try_run(
            |result| {
                let response = result.expect("chunked response");
                assert_eq!(response.status().as_u16(), 200);
                assert!(response.chunks().flatten().eq(b"hello, world"));
            },
            |cause| panic!("{cause:?}"),
        )
        .expect("chunked request execution");
    });
}

#[test]
fn preserves_segments() {
    AcceptScript::with(
        |acceptor| {
            peer::serve_each(acceptor, |stream, request| {
                assert_eq!(request.target(), "/scoped-chunked");
                framing::segmented(stream)
            })
        },
        |server| {
            let addr = server.addr();

            for flavor in FLAVORS {
                Request::get(
                    flavor,
                    addr,
                    flavor.try_config(addr).expect("HTTP host allocation"),
                    "/scoped-chunked",
                )
                .try_run(
                    |result| {
                        let response = result.expect("scoped response");
                        assert_eq!(response.status().as_u16(), 200);
                        assert_eq!(response.count().into_raw(), 2);
                        assert!(response.contiguous().is_none());
                        for (segment, expected) in response.chunks().zip([b'a', b'b']) {
                            assert_eq!(segment.len(), SEGMENT);
                            assert!(segment.iter().all(|byte| *byte == expected));
                        }
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("client scenario");
            }
            server
                .stop()
                .expect("peer thread")
                .expect("stop segmented peer");
        },
    )
    .expect("spawn segmented peer");
}

#[test]
fn decodes_large_body() {
    AcceptScript::with(
        |acceptor| {
            peer::serve_each(acceptor, |stream, request| {
                assert_eq!(request.target(), "/big-chunked");
                framing::large(stream)
            })
        },
        |server| {
            let addr = server.addr();

            Request::get(
                Flavor::Fixed,
                addr,
                Config::try_new("127.0.0.1").expect("HTTP host allocation"),
                "/big-chunked",
            )
            .try_run(
                |result| {
                    let response = result.expect("large chunked response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert_eq!(response.len(), CHUNK * CHUNKS, "full chunked body");
                    assert!(
                        response.chunks().flatten().all(|byte| *byte == b'x'),
                        "body intact"
                    );
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("large chunked request execution");
            server
                .stop()
                .expect("peer thread")
                .expect("stop large-chunk peer");
        },
    )
    .expect("spawn large-chunk peer");
}

#[test]
fn frames_large_chunk() {
    AcceptScript::with(
        |acceptor| {
            peer::serve_each(acceptor, |stream, request| {
                assert_eq!(request.target(), "/single-large-chunk");
                framing::single(stream)
            })
        },
        |server| {
            let addr = server.addr();

            let config = Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .wire_limit(BODY);
            Request::get(Flavor::Fixed, addr, config, "/single-large-chunk")
                .try_run(
                    |result| {
                        let response = result.expect("single chunk response");
                        assert_eq!(response.len(), BODY);
                        assert!(response.chunks().flatten().all(|byte| *byte == b'z'));
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("single chunk request execution");
            server
                .stop()
                .expect("peer thread")
                .expect("stop single-chunk peer");
        },
    )
    .expect("spawn single-chunk peer");
}

#[test]
fn decodes_trailers() {
    peer::with_wire(&["/chunked-trailers"], framing::TRAILERS, |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                flavor.try_config(addr).expect("HTTP host allocation"),
                "/chunked-trailers",
            )
            .try_run(
                |result| {
                    let response = result.expect("chunked response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(b"abcdef"));
                    assert_eq!(
                        response
                            .trailers()
                            .expect("chunked response trailers")
                            .get("x-checksum"),
                        Some(b"42".as_slice())
                    );
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("trailer request execution");
        }

        let observed = events::read(addr, "/chunked-trailers", |cause| panic!("{cause:?}"));
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"abcdef");
        assert_eq!(observed.trailers, 1);
        assert_eq!(observed.info, 0);
    });
}

#[test]
fn buffered_body_until_eof() {
    peer::with_wire(&["/eof"], framing::BUFFERED_EOF, |addr| {
        Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/eof",
        )
        .try_run(
            |result| {
                let response = result.expect("EOF response");
                assert_eq!(response.status().as_u16(), 200);
                assert!(response.chunks().flatten().eq(b"body until EOF"));
            },
            |cause| panic!("{cause:?}"),
        )
        .expect("EOF request execution");
    });
}

#[test]
fn streaming_body_until_eof() {
    peer::with_wire(&["/stream"], framing::STREAM_EOF, |addr| {
        let observed = events::read(addr, "/stream", |cause| panic!("{cause:?}"));
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"streamed body");
        assert_eq!(observed.trailers, 0);
        assert_eq!(observed.info, 0);
    });
}

#[test]
fn framing_failures_are_exact() {
    use sark_client::{Error, protocol};
    use sark_http::h1::{chunk, codec::decode::chunks, head::Boundary};

    let wires = [
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n".as_slice(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".as_slice(),
        b"HTTP/1.1 200".as_slice(),
        b"HTTP/1.1 200 OK\r\nContent-Length: invalid\r\n\r\n".as_slice(),
        b"HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n"
            .as_slice(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Padding: padding\r\n\r\n".as_slice(),
    ];
    for (index, wire) in wires.into_iter().enumerate() {
        peer::with_wire(&[], wire, |addr| {
            let config = Config::new(addr.to_string());
            let config = if index == 5 {
                config.head_limit(32)
            } else {
                config
            };
            Request::get(Flavor::Fixed, addr, config, "/")
                .try_run(
                    |result| {
                        let failure = result.err().expect("invalid response");
                        assert!(
                            matches!(
                                (index, failure.cause()),
                                (0, Error::Protocol(protocol::Error::IncompleteBody))
                                    | (1, Error::Protocol(protocol::Error::IncompleteChunked))
                                    | (2, Error::Protocol(protocol::Error::IncompleteHead))
                                    | (3, Error::Protocol(protocol::Error::Head(_)))
                                    | (
                                        4,
                                        Error::Protocol(protocol::Error::Chunk(
                                            chunks::Error::Framing(chunk::Error::Limit {
                                                axis: chunk::Axis::Body,
                                                actual: 1,
                                                maximum: 0,
                                            })
                                        ))
                                    )
                                    | (
                                        5,
                                        Error::Protocol(protocol::Error::HeadLimit(
                                            Boundary::TooLarge { limit: 32, .. }
                                        ))
                                    )
                            ),
                            "{failure:?}"
                        );
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("invalid response execution");
        });
    }
    peer::with_wire(
        &[],
        b"HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        |addr| {
            Request::get(Flavor::Fixed, addr, Config::new(addr.to_string()), "/")
                .try_run(
                    |result| {
                        let response = result.expect("empty response");
                        assert_eq!(response.status().as_u16(), 205);
                        assert_eq!(response.len(), 0);
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("empty request execution");
        },
    );
}

#[test]
fn sized_body_keeps_tail() {
    use sark_client::protocol::codec::output::DATA_LIMIT;

    let mut body = vec![0; 2 * DATA_LIMIT + 1];
    let end = body.len();
    body[end - 4..].copy_from_slice(b"tail");
    peer::with_body("", &body, |addr| {
        Request::get(Flavor::Fixed, addr, Config::new(addr.to_string()), "/")
            .try_run(
                |result| {
                    let response = result.expect("sized response");
                    assert_eq!(response.chunks().last(), Some(b"l".as_slice()));
                    assert_eq!(response.suffix::<4>(), Some(*b"tail"));
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("sized response execution");
    });
}
