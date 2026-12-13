use crate::common::headers::{self, Fields};
use sark_core::http::field::metadata::map::record::Entry;
use sark_grpc::{
    Code, Reason, Status,
    details::{Diagnostic, Fault},
    protocol::{request, response},
};

#[test]
fn rejects_misplaced_fields() {
    let path = Fields(
        &headers::REQUEST[..3],
        [
            Entry::new(b":path", b"/service/other"),
            Entry::new(b"content-type", b"application/grpc"),
            headers::REQUEST[4],
        ],
    );
    let message = Fields(
        &headers::REQUEST,
        [Entry::new(b"grpc-message", b"not-a-request-field")],
    );
    for error in [
        request::Head::from_fields(&path).err(),
        request::Head::from_fields(&message).err(),
    ] {
        assert_eq!(
            error.expect("invalid request").code(),
            Code::InvalidArgument
        );
    }
    let fields = Fields(&headers::RESPONSE, headers::TRAILERS);
    let status = response::Head::from_fields(&fields)
        .err()
        .expect("early status");
    assert_eq!(status.code(), Code::Internal);
}

#[test]
fn rejects_control_values() {
    let request = Fields(
        &headers::REQUEST,
        [Entry::new(b"grpc-ignored", b"raw\rvalue")],
    );
    let initial = Fields(
        &headers::RESPONSE,
        [Entry::new(b"grpc-message", b"raw\nvalue")],
    );
    let trailers = Fields(
        &headers::TRAILERS,
        [Entry::new(b"grpc-ignored", b"raw\0value")],
    );
    for error in [
        request::Head::from_fields(&request).err(),
        response::Head::from_fields(&initial).err(),
        Status::from_fields(&trailers).err(),
    ] {
        assert!(matches!(
            error.as_ref().map(Diagnostic::from),
            Some(Diagnostic::Local {
                code: Code::InvalidArgument,
                reason: Reason::FieldSection
            })
        ));
    }
}

#[test]
fn admits_plain_headers() {
    for encoding in [None, Some(b"identity".as_slice())] {
        let extra = encoding.map(|value| Entry::new(b"grpc-encoding", value));
        let fields = Fields(&headers::REQUEST, extra.as_slice());
        let head = request::Head::from_fields(&fields).expect("plain request");
        assert_eq!(head.path(), b"/service/method");
        assert_eq!(head.authority(), None);
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);

        let fields = Fields(&headers::RESPONSE, extra.as_slice());
        let head = response::Head::from_fields(&fields).expect("plain response");
        assert_eq!(head.metadata().values(b"grpc-encoding").next(), None);
    }
}

fn stored(error: Option<Status>, code: Code, fault: Fault) {
    let status = error.expect("invalid field");
    assert_eq!(status.code(), code);
    std::assert_matches!(Diagnostic::from(&status), Diagnostic::SectionStored(actual) if actual == fault);
}

#[test]
fn retains_field_faults() {
    let mut scheme = headers::REQUEST;
    scheme[1] = Entry::new(b":scheme", b"ftp");
    let request = &headers::REQUEST;
    let te = &request[..4];
    let identity = Entry::new(b"grpc-encoding", b"identity");
    for (base, extra, fault) in [
        (scheme.as_slice(), [].as_slice(), Fault::Metadata),
        (te, &[Entry::new(b"te", b"TrAiLeRs")], Fault::Te),
        (te, &[Entry::new(b"te", b"trailers, trailers")], Fault::Te),
        (request, &request[4..], Fault::Duplicate),
        (request, &[identity; 2], Fault::Duplicate),
    ] {
        let fields = Fields(base, extra);
        stored(
            request::Head::from_fields(&fields).err(),
            Code::InvalidArgument,
            fault,
        );
    }
    let gzip = [Entry::new(b"grpc-encoding", b"gzip")];
    stored(
        request::Head::from_fields(&Fields(request, gzip)).err(),
        Code::Unimplemented,
        Fault::RequestEncoding,
    );
    stored(
        response::Head::from_fields(&Fields(&headers::RESPONSE, gzip)).err(),
        Code::Internal,
        Fault::ResponseEncoding,
    );
}
