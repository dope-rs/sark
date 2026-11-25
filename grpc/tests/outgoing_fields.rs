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
    assert!(matches!(
        metadata.push(b"content-length", b"0"),
        Err(Error::ReservedName)
    ));
    assert!(metadata.is_empty());
}
