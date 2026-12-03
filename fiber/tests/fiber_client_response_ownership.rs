use common::client::Shutdown;
use common::client::runtime::peer;
use std::convert::Infallible;
pub mod common;

use common::client::{
    response::owners::{self, BODY_LEN, CHUNK},
    runtime::pools,
};
use o3::buffer::raw::Chunks as _;
use sark_client::{
    config::Config,
    process::{self, Process as _},
    reply,
};
use sark_http::{method::Method, payload::response::status};

#[test]
fn scoped_keeps_backing() {
    peer::with_get(&[], &owners::wire(), |addr| {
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
                    Ok::<_, Infallible>({
                        let client = app.handle;
                        app.wait().expect("fixed client readiness");
                        let result = app
                            .app
                            .drive(client.process(
                                Method::GET,
                                "/retained",
                                &[],
                                &[],
                                |response, _, _| {
                                    if work {
                                        Err(process::Error::Work(response))
                                    } else {
                                        Ok(response)
                                    }
                                },
                            ))
                            .expect("drive processed request")
                            .expect("processed response");
                        let scoped = if work {
                            result.err().expect("retained work error")
                        } else {
                            result.ok().expect("retained successful value")
                        };
                        let backing = [
                            scoped.chunks().nth(0).expect("first segment").as_ptr(),
                            scoped.chunks().nth(1).expect("second segment").as_ptr(),
                        ];
                        check_scope(
                            app.app
                                .drive(client.send(Method::GET, "/reuse", &[]))
                                .expect("drive reuse")
                                .expect("reused response"),
                        );
                        for ((segment, pointer), byte) in
                            scoped.chunks().zip(backing).zip([b'a', b'b'])
                        {
                            assert_eq!(segment.as_ptr(), pointer);
                            assert_eq!(segment.len(), CHUNK);
                            assert!(segment.iter().all(|value| *value == byte));
                        }
                        check_scope(scoped);
                    })
                },
                &mut Shutdown,
            )
            .unwrap_or_else(|cause| panic!("{}: {:?}", "fixed shutdown", cause.cause()));
        }
    });
}

fn check_scope(response: reply::Scoped<'_, '_>) {
    assert_eq!(response.status(), status::Code::OK);
    assert_eq!(
        response.headers().get("x-origin"),
        Some(b"fixture".as_slice())
    );
    assert_eq!(response.len(), BODY_LEN);
    assert_eq!(response.count().into_raw(), 2);
    assert!(response.contiguous().is_none());
    assert_eq!(
        response.trailers().expect("trailers").get("x-checksum"),
        Some(b"42".as_slice())
    );
}

#[test]
fn retains_scoped_fields() {
    use common::client::runtime::cases::{Flavor, request::Request};

    for body in [b"".as_slice(), b"payload".as_slice()] {
        let mut wire =
            b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nX-Head: retained\r\n\r\n"
                .to_vec();
        if !body.is_empty() {
            wire.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
            wire.extend_from_slice(body);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"0\r\nX-Tail: kept\r\n\r\n");
        peer::with_wire(&[], &wire, |addr| {
            Request::get(Flavor::Fixed, addr, Config::new(addr.to_string()), "/")
                .try_run(|result| {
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
                .unwrap_or_else(|cause| panic!("{}: {:?}", "response execution", cause.cause()));
        });
    }
}
