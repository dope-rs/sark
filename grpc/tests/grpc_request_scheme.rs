pub mod common;

use common::headers::{self, Fields};
use sark_grpc::{
    details::{Diagnostic, Fault},
    protocol::request,
};
use sark_http::field::metadata::map::record::Entry;

#[test]
fn rejects_scheme() {
    let mut fields = headers::REQUEST;
    fields[1] = Entry::new(b":scheme", b"ftp");
    let error = request::Head::from_fields(&Fields(&fields, []))
        .err()
        .expect("unsupported gRPC scheme");
    assert!(matches!(
        Diagnostic::from(&error),
        Diagnostic::SectionStored(Fault::Metadata)
    ));
}
