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
fn preserves_field_errors() {
    let mut fields = Metadata::new();
    for name in [b"content-length".as_slice(), b"grpc-status"] {
        assert_eq!(fields.push(name, b"0"), Err(Error::ReservedName));
        assert!(fields.is_empty());
    }
    for (name, index, byte) in [(b"-bin".as_slice(), 0, b'-'), (b"x.R", 2, b'R')] {
        assert_eq!(
            fields.push(name, b""),
            Err(Error::InvalidName { index, byte })
        );
        assert!(fields.is_empty());
    }
    assert_eq!(fields.push(b"x.y", b""), Err(Error::EmptyValue));
    assert_eq!(
        fields.push(b"x.y", b"a\t"),
        Err(Error::InvalidValue {
            index: 1,
            byte: b'\t'
        })
    );
    fields.push(b"x.y-bin", b"").expect("empty binary");
    assert_eq!(fields.len(), 1);
}
