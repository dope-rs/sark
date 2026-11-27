use common::client::{
    config::{Config as _, FLAVORS},
    response::framing::{self, BODY, CHUNK, CHUNKS, SEGMENT},
    runtime::peer,
};
use dope_test::harness::peer::AcceptScript;
pub mod common;

use std::str;

use common::client::runtime::cases::{Flavor, events, request::Request};
use sark_client::config::Config;

#[test]
fn decodes_body() {
    peer::with_wire(&["/chunked"], framing::CHUNKED, |addr| {
        let resp = Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/chunked",
        )
        .collect(
            |cause| panic!("{cause:?}"),
        );
        assert_eq!(resp.status().as_u16(), 200);
        let body = str::from_utf8(resp.body().as_slice()).expect("utf8 body");
        assert_eq!(body, "hello, world");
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
                .try_scoped(|result| {
                    let response = result.expect("scoped response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert_eq!(response.body().count().into_raw(), 2);
                    assert!(response.body().contiguous().is_none());
                    for (segment, expected) in response.body().segments().zip([b'a', b'b']) {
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

            let resp = Request::get(
                Flavor::Fixed,
                addr,
                Config::try_new("127.0.0.1").expect("HTTP host allocation"),
                "/big-chunked",
            )
            .collect(
                |cause| panic!("{cause:?}"),
            );
            assert_eq!(resp.status().as_u16(), 200);
            assert_eq!(
                resp.body().as_slice().len(),
                CHUNK * CHUNKS,
                "full chunked body reassembled"
            );
            assert!(
                resp.body().as_slice().iter().all(|&b| b == b'x'),
                "body intact"
            );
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
            let response = Request::get(
                Flavor::Fixed,
                addr,
                config,
                "/single-large-chunk",
            )
            .collect(
                |cause| panic!("{cause:?}"),
            );
            assert_eq!(response.body().as_slice().len(), BODY);
            assert!(response.body().as_slice().iter().all(|byte| *byte == b'z'));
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
        let [resp, dynamic] = FLAVORS.map(|flavor| {
            Request::get(
                flavor,
                addr,
                flavor.try_config(addr).expect("HTTP host allocation"),
                "/chunked-trailers",
            )
            .collect(
                |cause| panic!("{cause:?}"),
            )
        });
        for response in [&resp, &dynamic] {
            assert_eq!(response.status().as_u16(), 200);
            assert_eq!(response.body().as_slice(), b"abcdef");
            assert_eq!(
                response
                    .trailers()
                    .expect("chunked response trailers")
                    .get("x-checksum"),
                Some(b"42".as_slice())
            );
        }

        let observed = events::read(addr, "/chunked-trailers",
            |cause| panic!("{cause:?}"),
        );
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"abcdef");
        assert_eq!(observed.trailers, 1);
        assert_eq!(observed.info, 0);
    });
}

#[test]
fn buffered_body_until_eof() {
    peer::with_wire(&["/eof"], framing::BUFFERED_EOF, |addr| {
        let response = Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/eof",
        )
        .collect(
            |cause| panic!("{cause:?}"),
        );
        assert_eq!(response.status().as_u16(), 200);
        assert_eq!(response.body().as_slice(), b"body until EOF");
    });
}

#[test]
fn streaming_body_until_eof() {
    peer::with_wire(&["/stream"], framing::STREAM_EOF, |addr| {
        let observed = events::read(addr, "/stream",
            |cause| panic!("{cause:?}"),
        );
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
        b"HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n".as_slice(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Padding: padding\r\n\r\n".as_slice(),
    ];
    for (index, wire) in wires.into_iter().enumerate() {
        peer::with_wire(&[], wire, |addr| {
            let config = Config::new(addr.to_string());
            let config = if index == 5 { config.head_limit(32) } else { config };
            Request::get(Flavor::Fixed, addr, config, "/")
                .try_run(|result| {
                    let failure = result.err().expect("invalid response");
                    assert!(matches!(
                        (index, failure.cause()),
                        (0, Error::Protocol(protocol::Error::IncompleteBody))
                            | (1, Error::Protocol(protocol::Error::IncompleteChunked))
                            | (2, Error::Protocol(protocol::Error::IncompleteHead))
                            | (3, Error::Protocol(protocol::Error::Head(_)))
                            | (4, Error::Protocol(protocol::Error::Chunk(
                                chunks::Error::Framing(chunk::Error::Limit {
                                    axis: chunk::Axis::Body,
                                    actual: 1,
                                    maximum: 0,
                                })
                            )))
                            | (5, Error::Protocol(protocol::Error::HeadLimit(
                                Boundary::TooLarge { limit: 32, .. }
                            )))
                    ), "{failure:?}");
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
            let response = Request::get(
                Flavor::Fixed,
                addr,
                Config::new(addr.to_string()),
                "/",
            )
            .collect(
                |cause| panic!("{cause:?}"),
            );
            assert_eq!(response.status().as_u16(), 205);
            assert!(response.body().as_slice().is_empty());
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
        Request::get(
            Flavor::Fixed,
            addr,
            Config::new(addr.to_string()),
            "/",
        )
        .try_scoped(|result| {
            let response = result.expect("sized response");
            assert_eq!(response.body().segments().last(), Some(b"l".as_slice()));
            assert_eq!(response.body().suffix::<4>(), Some(*b"tail"));
        },
            |cause| panic!("{cause:?}"),
        )
        .expect("sized response execution");
    });
}

#[test]
fn head_proof() {
    use common::client::{Shutdown, runtime::pools};
    use dope_fiber::BlockOn as _;
    use o3::buffer::segments;
    use sark_client::{
        Error,
        protocol::{self, response::Event, sequence},
        reply::assembly::Assembly,
    };

    let wire = concat!(
        "HTTP/1.1 103 Early Hints\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        "1\r\nx\r\n0\r\nX-Tail: kept\r\n\r\n",
    );
    peer::with_get(&[], wire.as_bytes(), |addr| {
        pools::Plan::new(addr, Config::new(addr.to_string()), 1, 1)
            .expect("client plan")
            .enter(
                (),
                |mut app| {
                    app.wait().expect("client readiness");
                    let mut replies = Vec::new();
                    for _ in 0..3 {
                        let mut stream = app.app
                            .block_on(app.handle.stream_get("/"))
                            .expect("drive request")
                            .expect("response stream");
                        let mut events = Vec::new();
                        while let Some(event) = app.app
                            .block_on(stream.next_event())
                            .expect("drive response")
                        {
                            events.push(event.expect("response event"));
                        }
                        let events: [Event<'_>; 4] = events.try_into().expect("four response events");
                        replies.push(events);
                    }
                    let mut replies = replies.into_iter();
                    let pool = segments::source::ContiguousPool::try_new(segments::Plan {
                        segments: 1,
                        chains: 0,
                    })
                    .expect("body metadata");
                    let [info, head, data, trailers] = replies.next().expect("first response");
                    let waiting = Assembly::new(&pool);
                    assert!(matches!(
                        waiting.missing(),
                        Error::Protocol(protocol::Error::Sequence(error))
                            if error == sequence::Error::new(sequence::Phase::Head, sequence::Event::End)
                    ));
                    let waiting = waiting.accept(info)
                        .expect("informational head")
                        .continue_value()
                        .expect("wait for final head");
                    let mut body = waiting.accept(head)
                        .expect("final head")
                        .break_value()
                        .expect("body admission");
                    let Event::Data(ref bytes) = data else { panic!("data event") };
                    let pointer = bytes.as_slice().as_ptr();
                    body.accept(data).expect("body data");
                    let [info, head, data, early] = replies.next().expect("reordered events");
                    for (event, kind) in [
                        (data, sequence::Event::Data),
                        (early, sequence::Event::Trailers),
                    ] {
                        let error = Assembly::new(&pool).accept(event)
                            .err().expect("event before head");
                        assert!(matches!(
                            error,
                            Error::Protocol(protocol::Error::Sequence(error))
                                if error == sequence::Error::new(sequence::Phase::Head, kind)
                        ));
                    }
                    for (event, kind) in [
                        (info, sequence::Event::Informational),
                        (head, sequence::Event::Head),
                    ] {
                        let error = body.accept(event).expect_err("head after body admission");
                        assert!(matches!(
                            error,
                            Error::Protocol(protocol::Error::Sequence(error))
                                if error == sequence::Error::new(sequence::Phase::Body, kind)
                        ));
                    }
                    body.accept(trailers).expect("trailers");
                    let [info, head, data, trailers] = replies.next().expect("events after trailers");
                    for (event, kind) in [
                        (info, sequence::Event::Informational),
                        (head, sequence::Event::Head),
                        (data, sequence::Event::Data),
                        (trailers, sequence::Event::Trailers),
                    ] {
                        let error = body.accept(event).expect_err("event after trailers");
                        assert!(matches!(
                            error,
                            Error::Protocol(protocol::Error::Sequence(error))
                                if error == sequence::Error::new(sequence::Phase::Trailers, kind)
                        ));
                    }
                    let response = body.finish();
                    assert_eq!(
                        response.trailers().and_then(|fields| fields.get("X-Tail")),
                        Some(b"kept".as_slice()),
                    );
                    let body = response.into_body();
                    let data = body.contiguous().expect("one body segment");
                    assert_eq!(data.as_ptr(), pointer);
                    assert_eq!(data, b"x");
                },
                &mut Shutdown,
                |cause| panic!("{cause:?}"),
            )
            .expect("client shutdown");
    });
}
