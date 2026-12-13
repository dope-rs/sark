use sark_h2::conn;
pub mod common;

use common::headers::{self, Fields};
use sark_grpc::{
    Code, Status,
    details::{Binary, Diagnostic, RichStatus},
};
use sark_http::field::base64;
use sark_http::field::metadata::map::record::Entry;

#[test]
fn rejects_invalid_details() {
    for (wire, expected) in [(headers::CONFLICT, 7), (headers::DEFAULT_CODE, 0)] {
        let error = Status::from_fields(&Fields::details(wire))
            .err()
            .expect("code conflict");
        std::assert_matches!(
            Diagnostic::from(&error),
            Diagnostic::RichStatus(RichStatus::Code { status: Code::InvalidArgument, details }) if *details == expected
        );
    }
    let ok = Status::from_fields(&Fields::details(headers::OK_DETAILS))
        .err()
        .expect("details on OK");
    std::assert_matches!(
        Diagnostic::from(&ok),
        Diagnostic::RichStatus(RichStatus::Ok)
    );

    let bad = Status::from_fields(&Fields::details(headers::MALFORMED_DETAILS))
        .err()
        .expect("incomplete field");
    std::assert_matches!(
        Diagnostic::from(&bad),
        Diagnostic::RichStatus(RichStatus::Decode(_))
    );

    let fields = Fields::details(headers::BAD_BASE64_DETAILS);
    let status = Status::from_fields(&fields)
        .err()
        .expect("bad status details");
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
fn retains_binary_error() {
    for value in headers::BAD_BINARY {
        let fields = Fields(&headers::TRAILERS, [Entry::new(b"trace-bin", value)]);
        let error = Status::from_fields(&fields).err().expect("invalid base64");
        assert!(matches!(
            Diagnostic::from(&error),
            Diagnostic::Binary {
                field: Binary::Metadata,
                error: base64::Error::Byte {
                    index: 0,
                    byte: b'@'
                },
            }
        ));
        assert_eq!(error.code(), Code::InvalidArgument);
    }
}

#[test]
fn retains_connection_error() {
    let status = Status::from(headers::CONNECTION);
    assert!(matches!(
        Diagnostic::from(&status),
        Diagnostic::Connection(conn::Error::StreamLimit {
            active: 2,
            limit: 1
        })
    ));
    assert_eq!(status.code(), Code::ResourceExhausted);
}
