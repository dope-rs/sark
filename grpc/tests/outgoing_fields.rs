use sark_grpc::{
    metadata::{Error, Metadata},
    protocol::request,
};

#[test]
fn admits_pseudo_values() {
    let metadata = Metadata::new();
    assert!(request::Fields::new(b"/svc/Method\r", None, &metadata).is_err());
    assert!(request::Fields::new(b"/svc/Method", Some(b"host\n"), &metadata).is_err());
}

#[test]
fn reserves_framing() {
    let mut metadata = Metadata::new();
    for name in [b"content-length".as_slice(), b"grpc-status"] {
        std::assert_matches!(metadata.push(name, b"0"), Err(Error::ReservedName));
        assert!(metadata.is_empty());
    }
}
