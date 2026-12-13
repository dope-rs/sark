pub mod common;

use common::headers::{self, Fields};
use sark_grpc::{Code, Status};
use sark_http::field::{Encode as _, base64::Encoder, metadata::map::record::Entry};

#[test]
fn decodes_messages() {
    let fields = Fields(
        &headers::TRAILERS,
        [Entry::new(b"grpc-message", b"bad%2%FF")],
    );
    let status = Status::from_fields(&fields).expect("valid status");
    assert_eq!(status.code(), Code::Ok);
    assert_eq!(status.message(), Some("bad%2?"));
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
fn validates_status_domain() {
    let status = Status::from_fields(&Fields(&headers::TRAILERS, [])).expect("bare status");
    assert_eq!(status.code(), Code::Ok);
    assert_eq!(status.code().into_u8(), 0);
    assert_eq!(status.message(), None);

    for value in 1..=u8::MAX {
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
    let pair = [headers::TRAILERS[0], Entry::new(b"grpc-status", b"1")];
    for (fields, code) in [
        ([].as_slice(), Code::Internal),
        (pair.as_slice(), Code::InvalidArgument),
    ] {
        std::assert_matches!(Status::from_fields(&Fields(fields, [])), Err(error) if error.code() == code);
    }
    for (value, code) in headers::INVALID_STATUS_VALUES {
        let fields = Fields(&[], [Entry::new(b"grpc-status", value)]);
        std::assert_matches!(Status::from_fields(&fields), Err(error) if error.code() == code);
    }
}
