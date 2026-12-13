use common::client::Shutdown;
use common::client::runtime::peer;
use dope_fiber::session::Drive as _;
pub mod common;

use common::client::{response::framing, runtime::pools};
use o3::buffer::raw::Chunks as _;
use sark_client::{
    config::Config,
    process::{self, Process as _},
    protocol::codec::output::DATA_LIMIT,
    reply,
};
use sark_http::{method::Method, payload::response::status};

#[test]
fn scoped_keeps_backing() -> Result<(), peer::Run> {
    let wire = framing::chunks(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\nX-Origin: fixture\r\nTrailer: X-Checksum\r\n\r\n",
        DATA_LIMIT,
        b"ab",
        b"X-Checksum: 42\r\n\r\n",
    );
    peer::Reply::Get(&[], &wire).run(|addr| {
        for work in [false, true] {
            pools::Plan::new(
                addr,
                Config::try_new("127.0.0.1").expect("HTTP host allocation"),
                1,
                1,
            )
            .expect("fixed topology")
            .enter(
                (),
                |mut app| {
                    let client = app.handle;
                    app.wait().expect("fixed client readiness");
                    let result = app
                        .app
                        .drive(
                            (),
                            client.process(Method::GET, "/retained", &[], &[], |response, _, _| {
                                if work {
                                    Err(process::Error::Work(response))
                                } else {
                                    Ok(response)
                                }
                            }),
                        )
                        .expect("drive processed request")
                        .expect("processed response");
                    let scoped = if work {
                        result.err().expect("retained work error")
                    } else {
                        result.ok().expect("retained successful value")
                    };
                    let backing = {
                        let mut chunks = scoped.chunks();
                        [
                            chunks.next().expect("first segment").as_ptr(),
                            chunks.next().expect("second segment").as_ptr(),
                        ]
                    };
                    check_scope(
                        app.app
                            .drive((), client.send(Method::GET, "/reuse", &[]))
                            .expect("drive reuse")
                            .expect("reused response"),
                    );
                    for ((segment, pointer), byte) in scoped.chunks().zip(backing).zip(*b"ab") {
                        assert_eq!(segment.as_ptr(), pointer);
                        assert_eq!(segment.len(), DATA_LIMIT);
                        assert!(segment.iter().all(|value| *value == byte));
                    }
                    check_scope(scoped);
                },
                &mut Shutdown,
            )
            .expect("HTTP client execution");
        }
    })
}

fn check_scope(response: reply::Scoped<'_, '_>) {
    assert_eq!(response.status(), status::Code::OK);
    assert_eq!(
        response.headers().get("x-origin"),
        Some(b"fixture".as_slice())
    );
    assert_eq!(response.len(), DATA_LIMIT * 2);
    assert_eq!(response.count().into_raw(), 2);
    assert!(response.contiguous().is_none());
    assert_eq!(
        response.trailers().expect("trailers").get("x-checksum"),
        Some(b"42".as_slice())
    );
}

#[test]
fn retains_scoped_fields() -> Result<(), peer::Run> {
    use common::client::runtime::cases::Flavor;

    let head = b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nX-Head: retained\r\n\r\n";
    let tail = b"0\r\nX-Tail: kept\r\n\r\n";
    for (chunk, body) in [
        (b"".as_slice(), b"".as_slice()),
        (b"7\r\npayload\r\n", b"payload"),
    ] {
        let wire = [head.as_slice(), chunk, tail].concat();
        peer::Reply::Wire(&[], &wire).run(|addr| {
            Flavor::Fixed
                .get(addr, "/")
                .run(|result| {
                    let response = result.expect("scoped response");
                    assert_eq!(response.status(), status::Code::CREATED);
                    assert_eq!(
                        response.headers().get("x-head"),
                        Some(b"retained".as_slice())
                    );
                    assert_eq!(
                        response.trailers().expect("trailers").get("x-tail"),
                        Some(b"kept".as_slice()),
                    );
                    assert_eq!(response.contiguous(), Some(body));
                    assert_eq!(response.count().into_raw(), u32::from(!body.is_empty()));
                })
                .expect("drive request fixture");
        })?;
    }
    Ok(())
}
