pub mod common;

use common::headers;
use sark_grpc::{
    details::{Diagnostic, Fault},
    protocol::request,
};
use sark_http::field::metadata::map::Owned;

#[test]
fn rejects_unsupported_scheme() {
    let mut fields = headers::try_request([]).expect("request fields");
    fields[1] = Owned::try_new(b":scheme", b"ftp").expect("owned field");
    let error = request::Head::from_fields(&fields)
        .err()
        .expect("unsupported gRPC scheme");
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::Metadata)
    ));
}
