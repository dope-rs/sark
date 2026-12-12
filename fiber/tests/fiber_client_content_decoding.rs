use common::client::runtime::peer;
use dope_test::harness::peer::{AcceptScript, Stream};
pub mod common;

use o3::buffer::raw::Chunks as _;

use common::client::{
    config::FLAVORS,
    gzip::{self, Fragmented},
    runtime::cases::Request,
};
use sark_client::{Error, Safety, config::Config, reply::decode::Policy};
use sark_http::{method::Method, payload::compress::inflate};

const GZIP: &str = "Content-Encoding: gzip\r\n";

#[test]
fn decodes_gzip_body() -> Result<(), peer::Run> {
    let encoded = [gzip::DECODED, gzip::X, gzip::EMPTY].concat();
    for (member, expected) in [
        (encoded.as_slice(), b"decodedx".as_slice()),
        (gzip::EMPTY, &[]),
    ] {
        peer::Reply::body(GZIP, member, |addr| {
            for flavor in FLAVORS {
                Request::get(
                    flavor,
                    addr,
                    Config::new(addr.to_string()).decode(Policy::Strict),
                    "/",
                )
                .run(|result| {
                    let response = result.expect("HTTP response");
                    assert_eq!(response.status().as_u16(), 200);
                    assert!(response.chunks().flatten().eq(expected.iter()));
                    assert_eq!(response.count().into_raw(), u32::from(!expected.is_empty()));
                    assert!(response.headers().get("content-encoding").is_none());
                    assert!(response.headers().get("content-length").is_none());
                })
                .expect("drive request fixture");
            }
        })?;
    }
    Ok(())
}

#[test]
fn decodes_fragmented_gzip() {
    let mut member = Fragmented::default();
    AcceptScript::with(
        move |acceptor| {
            peer::Conn::serve::<false, peer::Error>(acceptor, move |stream: &Stream<'_>, request: peer::Request<'_>| {
                let body = member.bytes(request.target() == "/checksum");
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len(),
                );
                stream.write_all(head.as_bytes())?;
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
                        .wire_limit(Fragmented::WIRE)
                        .wire_memory(Fragmented::WIRE + 4096)
                        .plain_limit(Fragmented::PLAIN)
                        .plain_memory(Fragmented::PLAIN)
                };
                Request::get(flavor, server.addr(), config(), "/fragmented").run(|result| {
                    let response = result.expect("fragmented response");
                    let expected = (0..=u8::MAX).cycle().take(Fragmented::PLAIN);
                    assert!(response.chunks().flatten().copied().eq(expected));
                    assert!(response.headers().get("content-encoding").is_none());
                }).expect("drive request fixture");
                Request::get(flavor, server.addr(), config(), "/checksum").run(|result| {
                    let failure = result.err().expect("corrupt fragmented gzip");
                    assert!(matches!(failure.cause(),
                        Error::Decompression(inflate::DecodeError::Stream(cause))
                            if cause.error() == (inflate::Error::Checksum {
                                expected: Fragmented::CRC ^ 1, actual: Fragmented::CRC
                            })
                    ));
                }).expect("drive request fixture");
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
fn strict_rejects_bad_gzip() -> Result<(), peer::Run> {
    peer::Reply::body(GZIP, b"not actually gzip", |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .run(|outcome| {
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
            })
            .expect("drive request fixture");
        }
    })
}

#[test]
fn rejects_false_zero_size() -> Result<(), peer::Run> {
    let mut encoded = gzip::X.to_vec();
    let footer = encoded.len() - 4;
    encoded[footer..].fill(0);
    peer::Reply::body(GZIP, &encoded, |addr| {
        for flavor in FLAVORS {
            Request::get(flavor, addr, Config::new(addr.to_string()), "/")
                .run(|result| {
                        let failure = result.err().expect("false zero gzip size");
                        assert!(matches!(failure.cause(),
                            Error::Decompression(inflate::DecodeError::Stream(cause))
                                if matches!(cause.error(), inflate::Error::Length { expected: 0, actual: 1 })
                        ));
                    },
).expect("drive request fixture");
        }
    })
}

#[test]
fn rejects_decode_bomb() -> Result<(), peer::Run> {
    let encoded = gzip::BOMB.concat();
    peer::Reply::body(GZIP, &encoded, |addr| {
        for flavor in FLAVORS {
            let config = Config::new(addr.to_string())
                .decode(Policy::Strict)
                .plain_limit(4096);
            Request::get(flavor, addr, config, "/")
                .run(|outcome| {
                    let failure = outcome.err().expect("decompression bomb must be rejected");
                    assert!(matches!(
                        failure.cause(),
                        Error::Decompression(inflate::DecodeError::SizeLimit { actual, limit })
                            if *actual == 1024 * 1024 && *limit == 4096
                    ));
                })
                .expect("drive request fixture");
        }
    })
}

#[test]
fn honors_decode_memory() -> Result<(), peer::Run> {
    let limit = 4096;
    let encoded = gzip::REPEATED;
    peer::Reply::body(GZIP, encoded, |addr| {
        for flavor in FLAVORS {
            let strict = Config::new(addr.to_string())
                .decode(Policy::Strict)
                .plain_limit(limit)
                .plain_memory(1024);
            Request::get(flavor, addr, strict, "/")
                .run(|outcome| {
                    let failure = outcome.err().expect("strict decoded capacity must fail");
                    assert!(matches!(
                        failure.cause(),
                        Error::Decompression(inflate::DecodeError::Allocation {
                            requested,
                            available,
                            cause: o3::buffer::storage::AllocError::Budget(cause),
                        }) if *requested == limit && *available == 1024
                            && cause.into_parts().0.get() == *requested
                            && cause.into_parts().1 == *available
                    ));
                })
                .expect("drive request fixture");

            let lenient = Config::new(addr.to_string())
                .decode(Policy::Lenient)
                .plain_limit(limit)
                .plain_memory(1024);
            Request::get(flavor, addr, lenient, "/")
                .run(|result| {
                    let response = result.expect("retained gzip response");
                    assert!(response.chunks().flatten().eq(encoded));
                    assert_eq!(
                        response.headers().get("content-encoding"),
                        Some(b"gzip".as_slice())
                    );
                })
                .expect("drive request fixture");
        }
    })
}

#[test]
fn lenient_keeps_bad_gzip() -> Result<(), peer::Run> {
    let raw = b"not actually gzip";
    peer::Reply::body(GZIP, raw, |addr| {
        for flavor in FLAVORS {
            Request::get(
                flavor,
                addr,
                Config::new(addr.to_string()).decode(Policy::Lenient),
                "/",
            )
            .run(|result| {
                let response = result.expect("lenient response");
                assert_eq!(response.status().as_u16(), 200);
                assert!(response.chunks().flatten().eq(raw));
            })
            .expect("drive request fixture");
        }
    })
}

#[test]
fn transfer_content_codings() -> Result<(), peer::Run> {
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
        peer::Reply::Wire(&[], &wire).run(|addr| {
            Request::get(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .run(|result| {
                let response = result.expect("transfer-coded response");
                assert!(response.chunks().flatten().eq(body));
                assert_eq!(response.headers().get("content-encoding"), coding);
            })
            .expect("drive request fixture");
        })?;
    }
    for (fields, coding) in [
        (
            "Content-Encoding: gzip\r\nContent-Encoding: gzip\r\n",
            b"gzip".as_slice(),
        ),
        ("Content-Encoding: gzip, gzip\r\n", b"gzip, gzip".as_slice()),
    ] {
        peer::Reply::body(fields, NESTED, |addr| {
            Request::get(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                "/",
            )
            .run(|result| {
                let response = result.expect("nested-coded response");
                assert!(response.chunks().flatten().eq(NESTED));
                assert_eq!(response.headers().get("content-encoding"), Some(coding));
                assert_eq!(
                    response.headers().get("content-length"),
                    Some(NESTED.len().to_string().as_bytes()),
                );
            })
            .expect("drive request fixture");
        })?;
    }
    Ok(())
}

#[test]
fn empty_gzip_framing() -> Result<(), peer::Run> {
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
        peer::Reply::Wire(&[], wire).run(|addr| {
            Request::new(
                FLAVORS[0],
                addr,
                Config::new(addr.to_string()).decode(Policy::Strict),
                method,
                "/",
                &[],
                &[],
            )
            .run(|result| {
                let response = result.expect("body-free coded response");
                assert_eq!(response.len(), 0);
                assert_eq!(
                    response.headers().get("content-encoding"),
                    Some(b"gzip".as_slice()),
                );
            })
            .expect("drive request fixture");
        })?;
    }
    peer::Reply::body(GZIP, &[], |addr| {
        Request::get(
            FLAVORS[0],
            addr,
            Config::new(addr.to_string()).decode(Policy::Strict),
            "/",
        )
        .run(|result| {
            assert!(matches!(
                result.err().expect("empty coded entity").cause(),
                Error::Decompression(inflate::DecodeError::Stream(error))
                    if matches!(error.error(), inflate::Error::Eof {
                        part: inflate::Part::Header,
                        ..
                    })
            ));
        })
        .expect("drive request fixture");
    })
}

#[test]
fn member_limit() -> Result<(), peer::Run> {
    let encoded = [gzip::DECODED, gzip::DECODED].concat();
    peer::Reply::body(GZIP, &encoded, |addr| {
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
                .run(|result| {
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
                })
                .expect("drive request fixture");
            }
        }
    })
}
