use crate::common::client::runtime::cases::{Flavor, Request, events};
use crate::common::client::{
    config::{Config as _, FLAVORS},
    response::framing::{self, BODY, CHUNK, CHUNKS, CLOSE},
    runtime::peer,
};
use dope_test::harness::peer::AcceptScript;
use o3::buffer::raw::Chunks as _;
use sark_client::{config::Config, protocol::codec::output::DATA_LIMIT};

#[test]
fn decodes_body() -> Result<(), peer::Run> {
    for (path, wire, body) in [
        ("/chunked", framing::CHUNKED, b"hello, world".as_slice()),
        ("/eof", framing::BUFFERED_EOF, b"body until EOF"),
    ] {
        peer::Reply::Wire(&[path], wire).run(|addr| {
            let config = Config::try_new("127.0.0.1").expect("HTTP host allocation");
            Request::get(Flavor::Fixed, addr, config, path)
                .run(|result| {
                    let response = result.expect("buffered response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(body));
                })
                .expect("drive request fixture");
        })?;
    }
    Ok(())
}

#[test]
fn preserves_segments() -> Result<(), peer::Run> {
    let wire = framing::chunks(CLOSE, DATA_LIMIT, b"ab", b"\r\n");
    peer::Reply::Wire(&["/scoped-chunked"], &wire).run(|addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                flavor.try_config(addr).expect("HTTP host allocation"),
                "/scoped-chunked",
            )
            .run(|result| {
                let response = result.expect("scoped response");
                assert_eq!(response.status().as_u16(), 200);
                assert_eq!(response.count().into_raw(), 2);
                assert!(response.contiguous().is_none());
                for (segment, expected) in response.chunks().zip(*b"ab") {
                    assert_eq!(segment.len(), DATA_LIMIT);
                    assert!(segment.iter().all(|byte| *byte == expected));
                }
            })
            .expect("drive request fixture");
        }
    })
}

#[test]
fn decodes_large_body() -> Result<(), peer::Run> {
    let wire = framing::chunks(CLOSE, CHUNK, &[b'x'; CHUNKS], b"\r\n");
    peer::Reply::Wire(&["/big-chunked"], &wire).run(|addr| {
        Request::get(
            Flavor::Fixed,
            addr,
            Config::try_new("127.0.0.1").expect("HTTP host allocation"),
            "/big-chunked",
        )
        .run(|result| {
            let response = result.expect("large chunked response");
            assert_eq!(response.status().as_u16(), 200);
            assert_eq!(response.len(), CHUNK * CHUNKS, "full chunked body");
            assert!(response.chunks().flatten().all(|byte| *byte == b'x'));
        })
        .expect("drive request fixture");
    })
}

#[test]
fn frames_large_chunk() {
    AcceptScript::with(
        |acceptor| {
            peer::Conn::serve::<false, _>(acceptor, |stream, request| {
                assert_eq!(request.target(), "/single-large-chunk");
                stream.write_all(format!("{CLOSE}{BODY:x}\r\n").as_bytes())?;
                stream.write_all(&vec![b'z'; BODY])?;
                stream.write_all(b"\r\n0\r\n\r\n")
            })
        },
        |server| {
            let addr = server.addr();

            let config = Config::try_new("127.0.0.1")
                .expect("HTTP host allocation")
                .wire_limit(BODY);
            Request::get(Flavor::Fixed, addr, config, "/single-large-chunk")
                .run(|result| {
                    let response = result.expect("single chunk response");
                    assert_eq!(response.len(), BODY);
                    assert!(response.chunks().flatten().all(|byte| *byte == b'z'));
                })
                .expect("drive request fixture");
            server
                .stop()
                .expect("peer thread")
                .expect("stop single-chunk peer");
        },
    )
    .expect("spawn single-chunk peer");
}

#[test]
fn decodes_trailers() -> Result<(), peer::Run> {
    peer::Reply::Wire(&["/chunked-trailers"], framing::TRAILERS).run(|addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                flavor.try_config(addr).expect("HTTP host allocation"),
                "/chunked-trailers",
            )
            .run(|result| {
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
            })
            .expect("drive request fixture");
        }

        let observed =
            events::Capture::read(addr, "/chunked-trailers").expect("HTTP client execution");
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"abcdef");
        assert_eq!(observed.trailers, 1);
        assert_eq!(observed.info, 0);
    })
}

#[test]
fn streaming_body_until_eof() -> Result<(), peer::Run> {
    peer::Reply::Wire(&["/stream"], framing::STREAM_EOF).run(|addr| {
        let observed = events::Capture::read(addr, "/stream").expect("HTTP client execution");
        assert_eq!(observed.status, 200);
        assert_eq!(observed.body, b"streamed body");
        assert_eq!(observed.trailers, 0);
        assert_eq!(observed.info, 0);
    })
}

#[test]
fn exact_framing_failures() -> Result<(), peer::Run> {
    use sark_client::{Error::Protocol, protocol::Error};
    use sark_core::http::h1::head::Boundary;
    use sark_h1::http::{chunk, codec::decode::chunks};

    let wires: [&[u8]; 6] = [
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        b"HTTP/1.1 200",
        b"HTTP/1.1 200 OK\r\nContent-Length: invalid\r\n\r\n",
        b"HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-Padding: padding\r\n\r\n",
    ];
    for (index, wire) in wires.into_iter().enumerate() {
        peer::Reply::Wire(&[], wire).run(|addr| {
            let mut config = Config::new(addr.to_string());
            if index == 5 {
                config = config.head_limit(32);
            }
            Request::get(Flavor::Fixed, addr, config, "/")
                .run(|result| {
                    let failure = result.err().expect("invalid response");
                    std::assert_matches!(
                        (index, failure.cause()),
                        (0, Protocol(Error::IncompleteBody))
                            | (1, Protocol(Error::IncompleteChunked))
                            | (2, Protocol(Error::IncompleteHead))
                            | (3, Protocol(Error::Head(_)))
                            | (
                                4,
                                Protocol(Error::Chunk(chunks::Error::Framing(
                                    chunk::Error::Limit {
                                        axis: chunk::Axis::Body,
                                        actual: 1,
                                        maximum: 0,
                                    }
                                )))
                            )
                            | (
                                5,
                                Protocol(Error::HeadLimit(Boundary::TooLarge { limit: 32, .. }))
                            )
                    );
                })
                .expect("drive request fixture");
        })?;
    }
    peer::Reply::Wire(
        &[],
        b"HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    )
    .run(|addr| {
        Flavor::Fixed
            .get(addr, "/")
            .run(|result| {
                let response = result.expect("empty response");
                assert_eq!(response.status().as_u16(), 205);
                assert_eq!(response.len(), 0);
            })
            .expect("drive request fixture");
    })
}

#[test]
fn sized_body_keeps_tail() -> Result<(), peer::Run> {
    let mut body = vec![0; 2 * DATA_LIMIT + 1];
    let end = body.len();
    body[end - 4..].copy_from_slice(b"tail");
    peer::Reply::body("", &body, |addr| {
        Flavor::Fixed
            .get(addr, "/")
            .run(|result| {
                let response = result.expect("sized response");
                assert_eq!(response.chunks().last(), Some(b"l".as_slice()));
                assert_eq!(response.suffix::<4>(), Some(*b"tail"));
            })
            .expect("drive request fixture");
    })
}
