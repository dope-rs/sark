use common::client::runtime::peer;
use dope_test::harness::peer::{AcceptScript, Stream};
pub mod common;

use o3::buffer::raw::Chunks as _;

use common::client::{config::FLAVORS, gzip, runtime::cases::request::Request};
use sark_client::{Error, Safety, config::Config, reply::decode::Policy};
use sark_http::{method::Method, payload::compress::inflate};

const GZIP: &str = "Content-Encoding: gzip\r\n";

#[test]
fn decodes_gzip_body() {
    let payload = "decodedx";
    let encoded = [gzip::DECODED, gzip::X, gzip::EMPTY].concat();
    peer::with_body(GZIP, &encoded, |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .try_run(
                |result| {
                    let response = result.expect("HTTP response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(payload.as_bytes()));
                    assert!(response.headers().get("content-encoding").is_none());
                    assert!(response.headers().get("content-length").is_none());
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("HTTP request execution");
        }
    });
}

#[test]
fn decodes_fragmented_gzip() {
    let (payload, encoded) = gzip::fragmented();
    let wire_len = encoded.len();
    let crc = u32::from_le_bytes(
        encoded[wire_len - 8..wire_len - 4]
            .try_into()
            .expect("CRC bytes"),
    );
    let mut corrupt = encoded.clone();
    corrupt[wire_len - 8] ^= 1;
    AcceptScript::with(
        move |acceptor| {
            peer::serve_each(acceptor, move |stream: &mut &Stream<'_>, request: peer::Request<'_>| {
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {wire_len}\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(head.as_bytes())?;
                let body = if request.target() == "/checksum" { &corrupt } else { &encoded };
                for segment in body.chunks(4093) {
                    stream.write_all(segment)?;
                }
                Ok(())
            })
        },
        |server| {
            for flavor in FLAVORS {
                let config = || {
                    Config::new(server.addr().to_string())
                        .decode(Policy::Strict)
                        .wire_limit(wire_len)
                        .wire_memory(wire_len + 4096)
                        .plain_limit(payload.len())
                        .plain_memory(payload.len())
                };
                Request::get(flavor, server.addr(), config(), "/fragmented")
                    .try_run(
                        |result| {
                            let response = result.expect("fragmented response");
                            assert!(response.chunks().flatten().eq(payload.iter()));
                            assert!(response.headers().get("content-encoding").is_none());
                        },
                        |cause| panic!("{cause:?}"),
                    )
                    .expect("fragmented-gzip execution");
                Request::get(
                    flavor,
                    server.addr(),
                    config(),
                    "/checksum",
                )
                .try_run(|result| {
                    let failure = result.err().expect("corrupt fragmented gzip");
                    assert!(matches!(failure.cause(),
                        Error::Decompression(inflate::DecodeError::Stream(cause))
                            if cause.error() == (inflate::Error::Checksum { expected: crc ^ 1, actual: crc })
                    ));
                },
                    |cause| panic!("{cause:?}"),
                )
                .expect("corrupt fragmented-gzip execution");
            }
            server
                .stop()
                .expect("peer thread")
                .expect("stop fragmented-gzip peer");
        },
    )
    .expect("spawn fragmented-gzip peer");
}

#[test]
fn strict_rejects_bad_gzip() {
    peer::with_body(GZIP, b"not actually gzip", |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .try_run(
                |outcome| {
                    let failure = outcome.err().expect("strict must reject invalid gzip");
                    assert_eq!(failure.safety(), Safety::PossiblyCommitted);
                    assert!(matches!(
                        failure.cause(),
                        Error::Decompression(inflate::DecodeError::Stream(cause))
                            if matches!(cause.error(), inflate::Error::Header {
                                cause: inflate::HeaderFault::Magic { actual: [b'n', b'o'] },
                                ..
                            })
                    ));
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("HTTP request execution");
        }
    });
}

#[test]
fn rejects_false_zero_size() {
    let mut encoded = gzip::X.to_vec();
    let footer = encoded.len() - 4;
    encoded[footer..].fill(0);
    peer::with_body(GZIP, &encoded, |addr| {
        for flavor in FLAVORS {
            Request::get(flavor, addr, Config::new(addr.to_string()), "/")
                .try_run(
                    |result| {
                        let failure = result.err().expect("false zero gzip size");
                        assert!(matches!(failure.cause(),
                            Error::Decompression(inflate::DecodeError::Stream(cause))
                                if matches!(cause.error(), inflate::Error::Length { expected: 0, actual: 1 })
                        ));
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("zero-size gzip execution");
        }
    });
}

#[test]
fn rejects_decode_bomb() {
    let encoded = gzip::bomb();
    peer::with_body(GZIP, &encoded, |addr| {
        for flavor in FLAVORS {
            let config = Config::new(addr.to_string())
                .decode(Policy::Strict)
                .plain_limit(4096);
            Request::get(flavor, addr, config, "/")
                .try_run(
                    |outcome| {
                        let failure = outcome.err().expect("decompression bomb must be rejected");
                        assert!(matches!(
                            failure.cause(),
                            Error::Decompression(inflate::DecodeError::SizeLimit { actual, limit })
                                if *actual == 1024 * 1024 && *limit == 4096
                        ));
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("HTTP request execution");
        }
    });
}

#[test]
fn honors_decode_memory() {
    let plain_len = 4096;
    let encoded = gzip::REPEATED;
    peer::with_body(GZIP, encoded, |addr| {
        for flavor in FLAVORS {
            let strict = Config::new(addr.to_string())
                .decode(Policy::Strict)
                .plain_limit(plain_len)
                .plain_memory(1024);
            Request::get(flavor, addr, strict, "/")
                .try_run(
                    |outcome| {
                        let failure = outcome.err().expect("strict decoded capacity must fail");
                        assert!(matches!(
                            failure.cause(),
                            Error::Decompression(inflate::DecodeError::Allocation {
                                requested,
                                available,
                                cause: o3::buffer::resident::AllocError::Budget(cause),
                            }) if *requested == plain_len && *available == 1024
                                && cause.into_parts().0.get() == *requested
                                && cause.into_parts().1 == *available
                        ));
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("HTTP request execution");

            let lenient = Config::new(addr.to_string())
                .decode(Policy::Lenient)
                .plain_limit(plain_len)
                .plain_memory(1024);
            Request::get(flavor, addr, lenient, "/")
                .try_run(
                    |result| {
                        let response = result.expect("retained gzip response");
                        assert!(response.chunks().flatten().eq(encoded));
                        assert_eq!(
                            response.headers().get("content-encoding"),
                            Some(b"gzip".as_slice())
                        );
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("lenient gzip execution");
        }
    });
}

#[test]
fn lenient_keeps_bad_gzip() {
    let raw = b"not actually gzip";
    peer::with_body(GZIP, raw, |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                Config::new(addr.to_string()).decode(Policy::Lenient),
                "/",
            )
            .try_run(
                |result| {
                    let response = result.expect("lenient response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(raw));
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("lenient request execution");
        }
    });
}

#[test]
fn transfer_and_content_codings() {
    const MEMBER: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x2b\x48\xac\xcc\xc9\x4f\x4c\x01\x00\x15\x6a\x2c\x42\x07\x00\x00\x00";
    const NESTED: &[u8] = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x93\xef\xe6\x60\x00\x01\xa6\xff\xda\x1e\x6b\xce\x9c\xf4\xf7\x61\x64\x10\xcd\xd2\x71\x62\x07\x0a\x01\x00\x1e\x2f\xef\xfa\x1b\x00\x00\x00";
    for (fields, body, coding) in [
        ("Transfer-Encoding: chunked\r\n", MEMBER, None),
        (
            "Transfer-Encoding: gzip, chunked\r\n",
            NESTED,
            Some(b"gzip".as_slice()),
        ),
        (
            "Transfer-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n",
            NESTED,
            Some(b"gzip".as_slice()),
        ),
    ] {
        let mut wire = format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n{fields}\r\n{:x}\r\n",
            NESTED.len(),
        )
        .into_bytes();
        wire.extend_from_slice(NESTED);
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        peer::with_wire(&[], &wire, |addr| {
            Request::get(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .try_run(
                |result| {
                    let response = result.expect("transfer-coded response");
                    assert!(response.chunks().flatten().eq(body));
                    assert_eq!(response.headers().get("content-encoding"), coding);
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("transfer-coded request execution");
        });
    }
    for (fields, coding) in [
        (
            "Content-Encoding: gzip\r\nContent-Encoding: gzip\r\n",
            b"gzip".as_slice(),
        ),
        ("Content-Encoding: gzip, gzip\r\n", b"gzip, gzip".as_slice()),
    ] {
        peer::with_body(fields, NESTED, |addr| {
            Request::get(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .try_run(
                |result| {
                    let response = result.expect("nested-coded response");
                    assert!(response.chunks().flatten().eq(NESTED));
                    assert_eq!(response.headers().get("content-encoding"), Some(coding));
                    assert_eq!(
                        response.headers().get("content-length"),
                        Some(NESTED.len().to_string().as_bytes()),
                    );
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("nested-coded request execution");
        });
    }
}

#[test]
fn empty_gzip_framing() {
    for (method, wire) in [
        (
            Method::HEAD,
            b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 27\r\n\r\n".as_slice(),
        ),
        (
            Method::GET,
            b"HTTP/1.1 304 Not Modified\r\nContent-Encoding: gzip\r\nContent-Length: 27\r\n\r\n"
                .as_slice(),
        ),
        (
            Method::GET,
            b"HTTP/1.1 205 Reset Content\r\nContent-Encoding: gzip\r\nContent-Length: 0\r\n\r\n"
                .as_slice(),
        ),
    ] {
        peer::with_wire(&[], wire, |addr| {
            Request::new(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                method,
                "/",
                &[],
                &[],
            )
            .try_run(
                |result| {
                    let response = result.expect("body-free coded response");
                    assert_eq!(response.len(), 0);
                    assert_eq!(
                        response.headers().get("content-encoding"),
                        Some(b"gzip".as_slice()),
                    );
                },
                |cause| panic!("{cause:?}"),
            )
            .expect("body-free request execution");
        });
    }
    peer::with_body(GZIP, &[], |addr| {
        Request::get(
            FLAVORS[0],
            addr,
            Config::new(addr.to_string()).decode(Policy::Strict),
            "/",
        )
        .try_run(
            |result| {
                assert!(matches!(
                    result.err().expect("empty coded entity").cause(),
                    Error::Decompression(inflate::DecodeError::Stream(error))
                        if matches!(error.error(), inflate::Error::Eof {
                            part: inflate::Part::Header,
                            ..
                        })
                ));
            },
            |cause| panic!("{cause:?}"),
        )
        .expect("empty coded entity execution");
    });
}

#[test]
fn member_limit() {
    let encoded = [gzip::DECODED, gzip::DECODED].concat();
    peer::with_body(GZIP, &encoded, |addr| {
        for policy in [Policy::Strict, Policy::Lenient] {
            for limit in [7, 14] {
                Request::get(
                    FLAVORS[0],
                    addr,
                    Config::new(addr.to_string())
                        .decode(policy)
                        .plain_limit(limit),
                    "/",
                )
                .try_run(
                    |result| {
                        if limit == 7 && policy == Policy::Strict {
                            assert!(matches!(
                                result.err().expect("member limit").cause(),
                                Error::Decompression(inflate::DecodeError::SizeLimit {
                                    actual,
                                    limit,
                                }) if actual > limit
                            ));
                        } else {
                            let response = result.expect("decoded or retained response");
                            if limit == 7 {
                                assert!(response.chunks().flatten().eq(encoded.iter()));
                                assert_eq!(
                                    response.headers().get("content-encoding"),
                                    Some(b"gzip".as_slice()),
                                );
                            } else {
                                assert!(response.chunks().flatten().eq(b"decodeddecoded"));
                                assert!(response.headers().get("content-encoding").is_none());
                            }
                        }
                    },
                    |cause| panic!("{cause:?}"),
                )
                .expect("member limit execution");
            }
        }
    });
}
