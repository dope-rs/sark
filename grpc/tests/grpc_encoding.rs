pub mod common;

use common::headers::{self, Fields};
use sark_grpc::{
    Code,
    details::{Diagnostic, Fault},
    protocol::{request, response},
};
use sark_http::field::metadata::map::record::Entry;

#[test]
fn admits_plain_headers() {
    for encoding in [None, Some(b"identity".as_slice())] {
        let extra = encoding.map(|value| Entry::new(b"grpc-encoding", value));
        let fields = Fields(&headers::REQUEST, extra.as_slice());
        let head = request::Head::from_fields(&fields).expect("plain request");
        assert_eq!(head.path(), b"/service/method");
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);

        let fields = Fields(&headers::RESPONSE, extra.as_slice());
        let head = response::Head::from_fields(&fields).expect("plain response");
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);
    }
}

#[test]
fn rejects_request() {
    let fields = Fields(&headers::REQUEST, [Entry::new(b"grpc-encoding", b"gzip")]);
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
fn rejects_duplicate() {
    let fields = Fields(
        &headers::REQUEST,
        [
            Entry::new(b"grpc-encoding", b"identity"),
            Entry::new(b"grpc-encoding", b"identity"),
        ],
    );
    let status = request::Head::from_fields(&fields)
        .err()
        .expect("one message encoding");
    assert!(matches!(
        Diagnostic::from(&status),
        Diagnostic::SectionStored(Fault::Duplicate)
    ));
}

#[test]
fn rejects_response() {
    let fields = Fields(&headers::RESPONSE, [Entry::new(b"grpc-encoding", b"gzip")]);
    let error = response::Head::from_fields(&fields)
        .err()
        .expect("unsupported response encoding");
    assert_eq!(error.code(), Code::Internal);
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::ResponseEncoding)
    ));
}
