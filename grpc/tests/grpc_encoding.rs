pub mod common;

use common::headers;
use sark_grpc::{
    Code,
    details::{Diagnostic, Fault},
    protocol::{request, response},
};
use sark_http::field::metadata::map::Owned;

#[test]
fn admits_plain_headers() {
    for encoding in [None, Some(b"identity".as_slice())] {
        let extra =
            encoding.map(|value| Owned::try_new(b"grpc-encoding", value).expect("encoding field"));
        let fields = headers::try_request(extra).expect("request fields");
        let head = request::Head::from_fields(&fields).expect("plain request");
        assert_eq!(head.path(), b"/service/method");
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);

        let extra =
            encoding.map(|value| Owned::try_new(b"grpc-encoding", value).expect("encoding field"));
        let fields = headers::try_response(extra).expect("response fields");
        let head = response::Head::from_fields(&fields).expect("plain response");
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);
    }
}

#[test]
fn rejects_unsupported_request_encoding() {
    let fields =
        headers::try_request([Owned::try_new(b"grpc-encoding", b"gzip").expect("encoding field")])
            .expect("request fields");
    let status = request::Head::from_fields(&fields)
        .err()
        .expect("unsupported request encoding");
    assert_eq!(status.code(), Code::Unimplemented);
    assert!(matches!(
        Diagnostic::from(&status),
        Diagnostic::SectionStored(Fault::RequestEncoding)
    ));
}

#[test]
fn rejects_duplicate_encoding() {
    let fields = headers::try_request([
        Owned::try_new(b"grpc-encoding", b"identity").expect("first encoding"),
        Owned::try_new(b"grpc-encoding", b"identity").expect("second encoding"),
    ])
    .expect("request fields");
    let status = request::Head::from_fields(&fields)
        .err()
        .expect("one message encoding");
    assert!(matches!(
        Diagnostic::from(&status),
        Diagnostic::SectionStored(Fault::Duplicate)
    ));
}

#[test]
fn rejects_response_encoding_locally() {
    let fields =
        headers::try_response([Owned::try_new(b"grpc-encoding", b"gzip").expect("encoding")])
            .expect("response fields");
    let error = response::Head::from_fields(&fields)
        .err()
        .expect("unsupported response encoding");
    assert_eq!(error.code(), Code::Internal);
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::ResponseEncoding)
    ));
}
