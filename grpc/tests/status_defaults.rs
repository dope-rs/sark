use common::headers::{self, Fields};
use sark_grpc::details::{Binary, Diagnostic};
use sark_http::field::base64;
pub mod common;

use sark_grpc::{Code, Status};
use sark_http::field::{Encode as _, base64::Encoder, metadata::map::record::Entry};

#[test]
fn decodes_absent_message() {
    let fields = Fields(&headers::TRAILERS, []);
    let status = Status::from_fields(&fields).expect("status without a message is valid");
    assert_eq!(status.code(), Code::Ok);
    assert_eq!(status.message(), None);
}

#[test]
fn folds_large_details() {
    let raw = headers::LARGE;
    let encoder = Encoder::padded(raw);
    let mut encoded = Vec::with_capacity(encoder.encoded_len());
    encoder.try_write(&mut encoded).expect("field emission");
    let fields = Fields::details((b"3", &encoded));
    let status = Status::from_fields(&fields).expect("large status details are valid");

    assert_eq!(status.details(), Some(raw));
}

#[test]
fn keeps_malformed_escapes() {
    let fields = Fields(
        &headers::TRAILERS,
        [Entry::new(b"grpc-message", b"bad%2%FF")],
    );
    let status = Status::from_fields(&fields).expect("malformed escapes remain valid status data");

    assert_eq!(status.message(), Some("bad%2?"));
}

#[test]
fn rejects_bad_details() {
    let fields = Fields::details(headers::BAD_BASE64_DETAILS);
    let Err(status) = Status::from_fields(&fields) else {
        panic!("bad status details");
    };

    assert_eq!(status.code(), Code::Internal);
    assert!(matches!(
        Diagnostic::from(&status),
        Diagnostic::Binary {
            field: Binary::Details,
            error: base64::Error::Length { actual: 1 },
        }
    ));
}

#[test]
fn rejects_duplicate_status() {
    let fields = Fields(&headers::TRAILERS, [Entry::new(b"grpc-status", b"1")]);
    std::assert_matches!(
        Status::from_fields(&fields),
        Err(status) if status.code() == Code::InvalidArgument
    );
}

#[test]
fn validates_status_domain() {
    for value in 0..=u8::MAX {
        let text = value.to_string();
        let fields = Fields(&[], [Entry::new(b"grpc-status", text.as_bytes())]);
        let result = Status::from_fields(&fields);
        if value <= 16 {
            let status = result.expect("represented status is valid");
            assert_eq!(status.code().into_u8(), value);
        } else {
            std::assert_matches!(result, Err(error) if error.code() == Code::Internal);
        }
    }
}

#[test]
fn requires_status_value() {
    std::assert_matches!(
        Status::from_fields(&Fields(&[], [])),
        Err(error) if error.code() == Code::Internal
    );

    for (value, code) in headers::INVALID_STATUS_VALUES {
        let fields = Fields(&[], [Entry::new(b"grpc-status", value)]);
        std::assert_matches!(Status::from_fields(&fields), Err(error) if error.code() == code);
    }
}
