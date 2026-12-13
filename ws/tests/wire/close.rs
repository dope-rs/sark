use sark_ws::{
    fragment,
    inbound::{Close, Fault},
};

#[test]
fn retains_payload() {
    let bytes = b"\x03\xe8done";
    let close = Close::parse(bytes).expect("close");
    assert_eq!(close.payload().as_ptr(), bytes.as_ptr());
    assert_eq!(close.code(), Some(1000));
    assert_eq!(close.reason(), "done");
    assert!(Close::parse(&[]).expect("close").code().is_none());
    for code in [1003u16, 1011, 3000, 4999] {
        let bytes = code.to_be_bytes();
        assert_eq!(
            Close::parse(&bytes).map(|close| close.code()),
            Ok(Some(code))
        );
    }
}

#[test]
fn rejects_lengths() {
    assert_eq!(
        Close::parse(&[0; 126]).err(),
        Some(Fault::Control {
            fin: true,
            length: 126
        })
    );
    assert_eq!(
        Close::parse(&[0]).err(),
        Some(Fault::CloseLength {
            actual: 1,
            required: 2
        })
    );
}

#[test]
fn rejects_contents() {
    for code in [999u16, 1004, 1005, 1015, 5000] {
        assert_eq!(
            Close::parse(&code.to_be_bytes()).err(),
            Some(Fault::CloseCode { actual: code })
        );
    }
    assert_eq!(
        Close::parse(&[0x03, 0xe8, 0xff]).err(),
        Some(Fault::CloseText(fragment::Utf8 {
            valid: 0,
            error: Some(1)
        }))
    );
}
