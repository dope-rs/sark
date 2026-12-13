use crate::common::headers::{self, Capture};
use std::hint;

use dope_test::alloc::Tracker;
use sark_core::manifold::stream::Boundary;
use sark_grpc::{
    Code, Status,
    metadata::Metadata,
    protocol::{request, response},
};
use sark_h2::conn::machine::Connection;
use sark_http::field::metadata::block::Response;
use sark_http::field::metadata::{
    map::{Owned, record::Entry},
    packed::prefix::Prefix,
};

#[test]
fn request_reuse_is_zero() {
    let mut conn = Connection::<Response>::try_new().expect("valid client connection");
    conn.consume(usize::MAX);
    let mut metadata = Metadata::new();
    metadata
        .push(b"x-owner", b"retained")
        .expect("valid owner metadata");

    let send = |conn: &mut Connection<Response>| {
        conn.egress()
            .request(
                request::Fields::new(b"/svc/Method", Some(b"localhost"), &metadata)
                    .expect("valid request fields"),
                Boundary::End,
            )
            .expect("request admission");
    };
    send(&mut conn);
    conn.consume(usize::MAX);
    Tracker::no_alloc(|| send(&mut conn));
}

#[test]
fn decode_packs_once() {
    use o3::buffer::pool::CreateError;
    use sark_grpc::details::Diagnostic;

    let metadata = Metadata::new();
    let fields = Capture::try_collect(
        request::Fields::new(b"/service/method", Some(b"localhost"), &metadata)
            .expect("valid request fields")
            .with_scheme(request::Scheme::Https),
    )
    .expect("emitted fields");
    let (head, (allocs, _)) = Tracker::usage(|| request::Head::from_fields(&fields));
    let head = head.expect("decoded request");
    assert_eq!(allocs, 1);
    assert_eq!(head.path(), b"/service/method");
    assert_eq!(head.authority(), Some(b"localhost".as_slice()));

    let mut fields = Vec::with_capacity(headers::STATUS.len());
    for field in headers::STATUS {
        fields.push(Owned::try_from(field).expect("status field"));
    }
    let error = Tracker::fail_after(0, || Status::from_fields(&fields))
        .err()
        .expect("section storage allocation must fail");
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::Pool(CreateError::Exhausted(_))
    ));
    let (status, (allocs, _)) = Tracker::usage(|| Status::from_fields(&fields));
    let status = status.expect("valid status fields decode");
    assert_eq!(allocs, 1);
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), Some("terminal \u{2603}\n"));
    assert_eq!(status.details(), Some(headers::DETAILS));
    assert_eq!(
        status.metadata().values(b"x-trace").next(),
        Some(b"42".as_slice())
    );
    let ((first, second), (allocs, bytes)) = Tracker::usage(|| {
        (
            hint::black_box(status.message()).map(str::as_ptr),
            hint::black_box(status.message()).map(str::as_ptr),
        )
    });
    assert_eq!((allocs, bytes), (0, 0));
    assert_eq!(
        first, second,
        "the retained message borrow must stay stable"
    );
}

#[test]
fn metadata_packs_once() {
    assert!(matches!(
        Metadata::try_with(usize::MAX),
        Err(sark_grpc::metadata::Error::Pack(
            sark_http::field::metadata::map::Error::Reserve(o3::alloc::Error::Overflow)
        ))
    ));
    const CAPACITY: usize =
        2 * Prefix::LEN + b"x-request-id".len() + b"42".len() + b"trace-bin".len() + 4;

    let (metadata, (allocs, _)) = Tracker::usage(|| {
        let mut metadata = Metadata::try_with(CAPACITY).expect("metadata capacity");
        metadata
            .push(b"x-request-id", b"42")
            .expect("valid request metadata");
        metadata
            .push(b"trace-bin", &[0, 1, 2, 255])
            .expect("valid binary metadata");
        metadata
    });

    assert_eq!(allocs, 1);
    let wire = Capture::try_collect(response::Initial(&metadata)).expect("metadata");
    assert!(wire.iter().skip(headers::RESPONSE.len()).eq([
        Entry::new(b"x-request-id", b"42"),
        Entry::new(b"trace-bin", b"AAEC/w"),
    ]));
}
