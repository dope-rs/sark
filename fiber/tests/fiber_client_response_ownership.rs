use common::client::Shutdown;
use common::client::runtime::peer;
pub mod common;

use common::client::{
    response::owners::{self, BODY_LEN, CHUNK, SCOPED_ALLOCATIONS, Value},
    runtime::{origins, pools},
};
use dope_fiber::BlockOn;
use dope_test::alloc::Tracker;
use sark_client::{
    Error, Safety,
    reply::{self, detach, detach::Part},
};
use sark_client::{
    config::Config,
    process::{self, Process as _},
};
use sark_http::{method::Method, payload::response::status};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn shape_and_ceiling() {
    peer::with_get(&[], &owners::wire(), |addr| {
        let check = |response: Value<'_, '_>| match response {
            Value::Scoped(response) => check_scope(response),
            Value::Retained(response) => check_keep(response),
            Value::Contiguous(response) => check_flat(response),
        };
        let fixed = pools::Plan::new(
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
                owners::try_measure(
                    &mut app.app,
                    client.send(Method::GET, "/warm", &[]),
                    || client.send(Method::GET, "/scoped", &[]),
                    || client.retain(Method::GET, "/retained", &[]),
                    || client.collect(Method::GET, "/flat", &[]),
                    check,
                )
                .expect("measure fixed responses")
            },
            &mut Shutdown,
            |cause| panic!("{cause:?}"),
        )
        .expect("fixed shutdown");
        let dynamic = origins::Plan::new(Config::new(addr.to_string()), 1, 1, 1)
            .expect("on-demand topology")
            .enter(
                (),
                |mut app| {
                    let client = app.handle;
                    owners::try_measure(
                        &mut app.app,
                        client.send(Method::GET, "/warm", &[]),
                        || client.send(Method::GET, "/scoped", &[]),
                        || client.retain(Method::GET, "/retained", &[]),
                        || client.collect(Method::GET, "/flat", &[]),
                        check,
                    )
                    .expect("measure on-demand responses")
                },
                &mut Shutdown,
                |cause| panic!("{cause:?}"),
            )
            .expect("on-demand shutdown");
        for [scoped, retained, flat] in [fixed, dynamic] {
            assert_eq!(
                scoped.0, SCOPED_ALLOCATIONS,
                "scoped E2E response allocated {scoped:?}"
            );
            assert!(
                retained.0 <= scoped.0 + 2,
                "retained E2E response allocated {retained:?} over baseline {scoped:?}"
            );
            assert_eq!(
                flat.0,
                scoped.0 + 1,
                "flat E2E response allocated {flat:?} over baseline {scoped:?}"
            );
            assert!(
                retained.1 < scoped.1 + CHUNK,
                "retained copied a body-sized region: {retained:?} over baseline {scoped:?}"
            );
            assert!(
                flat.1 >= scoped.1 + BODY_LEN,
                "flat did not materialize the full body: {flat:?} over baseline {scoped:?}"
            );
        }
    });
}

#[test]
fn retained_keeps_backing() {
    peer::with_get(&[], &owners::wire(), |addr| {
        for work in [false, true] {
            let response = pools::Plan::new(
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
                        .block_on(client.process(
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
                        scoped.body().segments().nth(0).expect("first segment").as_ptr(),
                        scoped.body().segments().nth(1).expect("second segment").as_ptr(),
                    ];
                    check_scope(
                        app.app
                            .block_on(client.send(Method::GET, "/reuse", &[]))
                            .expect("drive reuse")
                            .expect("reused response"),
                    );
                    let retained = scoped.try_retain().expect("retain response");
                    assert_eq!(
                        retained
                            .body()
                            .segments()
                            .nth(0)
                            .expect("retained first")
                            .as_ptr(),
                        backing[0]
                    );
                    assert_eq!(
                        retained
                            .body()
                            .segments()
                            .nth(1)
                            .expect("retained second")
                            .as_ptr(),
                        backing[1]
                    );
                    retained
                },
                &mut Shutdown,
                |cause| panic!("{cause:?}"),
            )
            .expect("fixed shutdown");
            check_keep(response);
        }
    });
}

#[test]
fn failures_keep_provenance() {
    use o3::buffer::segments::Count;

    peer::with_get(&[], &owners::wire(), |addr| {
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
                let warm = app
                    .app
                    .block_on(client.send(Method::GET, "/warm", &[]))
                    .expect("drive warm request")
                    .expect("warm response");
                check_scope(warm);

                let retained = (Tracker::fail_after(SCOPED_ALLOCATIONS, || {
                    app.app
                        .block_on(client.retain(Method::GET, "/retained", &[]))
                })
                .expect("drive retained failure"))
                .err()
                .expect("retained detach must fail");
                let (cause, safety) = retained.into_parts();
                assert!((safety) == (Safety::PossiblyCommitted));
                assert!(matches!(
                    &cause,
                    Error::Detach(detach::Error::Metadata {
                        segments: Count::TWO,
                        ..
                    })
                ));

                let flat = (Tracker::fail_after(SCOPED_ALLOCATIONS, || {
                    app.app.block_on(client.collect(Method::GET, "/flat", &[]))
                })
                .expect("drive flat failure"))
                .err()
                .expect("flat detach must fail");
                let (cause, safety) = flat.into_parts();
                assert!((safety) == (Safety::PossiblyCommitted));
                let (parts, bytes) = match cause {
                    Error::Detach(detach::Error::StorageExhausted {
                        parts,
                        requested: bytes,
                        ..
                    }) => Some((parts, bytes)),
                    _ => None,
                }
                .expect("flat detach must report storage exhaustion");
                assert!(parts.contains(Part::Body));
                assert!(bytes >= BODY_LEN);
            },
            &mut Shutdown,
            |cause| panic!("{cause:?}"),
        )
        .expect("fixed shutdown");
    });
}

fn check_scope(response: reply::Scoped<'_, '_>) {
    assert_eq!(response.status(), status::Code::OK);
    assert_eq!(response.body().len(), BODY_LEN);
    assert_eq!(response.body().count().into_raw(), 2);
    assert_eq!(
        response.trailers().expect("trailers").get("x-checksum"),
        Some(b"42".as_slice())
    );
}

fn check_keep(response: reply::Retained) {
    assert_eq!(response.status(), status::Code::OK);
    assert_eq!(
        response.headers().get("x-origin"),
        Some(b"fixture".as_slice())
    );
    assert_eq!(response.body().len(), BODY_LEN);
    assert_eq!(response.body().count().into_raw(), 2);
    assert!(response.body().contiguous().is_none());
    assert!(
        response
            .body()
            .segments()
            .nth(0)
            .expect("first segment")
            .iter()
            .all(|byte| *byte == b'a')
    );
    assert!(
        response
            .body()
            .segments()
            .nth(1)
            .expect("second segment")
            .iter()
            .all(|byte| *byte == b'b')
    );
    assert_eq!(
        response.trailers().expect("trailers").get("x-checksum"),
        Some(b"42".as_slice())
    );
}

fn check_flat(response: reply::Contiguous) {
    assert_eq!(response.status(), status::Code::OK);
    assert_eq!(
        response.headers().get("x-origin"),
        Some(b"fixture".as_slice())
    );
    assert_eq!(response.body().len(), BODY_LEN);
    assert!(response.body()[..CHUNK].iter().all(|byte| *byte == b'a'));
    assert!(response.body()[CHUNK..].iter().all(|byte| *byte == b'b'));
    assert_eq!(
        response.trailers().expect("trailers").get("x-checksum"),
        Some(b"42".as_slice())
    );
}

#[test]
fn detached_small_shapes_keep_unique_fields() {
    use common::client::runtime::cases::{Flavor, request::Request};

    for body in [b"".as_slice(), b"payload".as_slice()] {
        let mut wire = b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nX-Head: retained\r\n\r\n".to_vec();
        if !body.is_empty() {
            wire.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
            wire.extend_from_slice(body);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"0\r\nX-Tail: kept\r\n\r\n");
        peer::with_wire(&[], &wire, |addr| {
            let response = Request::get(
                Flavor::Fixed,
                addr,
                Config::new(addr.to_string()),
                "/",
            )
            .try_scoped(|result| {
                let response = result.expect("scoped response");
                let head = response.headers().get("x-head").expect("header").as_ptr();
                let tail = response.trailers().expect("trailers").as_bytes().as_ptr();
                let data = response.body().contiguous().expect("one body range").as_ptr();
                let (response, allocations) = Tracker::count(|| response.try_retain());
                let response = response.expect("unique retained response");
                assert_eq!(allocations, 0);
                assert_eq!(response.headers().get("x-head").expect("header").as_ptr(), head);
                assert_eq!(response.trailers().expect("trailers").as_bytes().as_ptr(), tail);
                if !body.is_empty() {
                    assert_eq!(response.body().contiguous().expect("body").as_ptr(), data);
                }
                response
            },
                |cause| panic!("{cause:?}"),
            )
            .expect("response execution");
            assert_eq!(response.status(), status::Code::CREATED);
            assert_eq!(response.headers().get("x-head"), Some(b"retained".as_slice()));
            assert_eq!(
                response.trailers().expect("trailers").get("x-tail"),
                Some(b"kept".as_slice()),
            );
            assert_eq!(response.body().contiguous(), Some(body));
            assert_eq!(response.body().count().into_raw(), u32::from(!body.is_empty()));
        });
    }
}
