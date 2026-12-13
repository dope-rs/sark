use sark_core::http::field::base64;
use sark_ws::upgrade::{Key, KeyError};

#[test]
fn parses_only_canonical() {
    let key = Key::from_nonce(*b"the sample nonce");
    assert_eq!(key.as_bytes(), b"dGhlIHNhbXBsZSBub25jZQ==");
    assert!(Key::parse(key.as_bytes()) == Ok(key));
    assert_eq!(key.accept(), *b"s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    for (wire, error) in [
        (
            b"AAAAAAAAAAAAAAAAAAAAAAAA",
            KeyError::Decoded { actual: 18 },
        ),
        (
            b"dGhlIHNhbXBsZSBub25jZ!==",
            KeyError::Base64(base64::Error::Byte {
                index: 21,
                byte: b'!',
            }),
        ),
    ] {
        assert_eq!(Key::parse(wire).err(), Some(error));
    }
}
