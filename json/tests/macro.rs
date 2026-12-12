use sark_json::{parsing, writing};
pub mod common;
use crate::common::decode::Number;

#[test]
fn direct_codegen() {
    let message = <Number as parsing::Decode>::decode_ref(br#"{"value":7}"#)
        .expect("the literal message must decode");
    assert_eq!(message.value, 7);
    assert_eq!(
        writing::TryEncode::try_encode(&message).expect("encode"),
        br#"{"value":7}"#
    );
}

#[sark_json::json(encode)]
struct Widths {
    head: u64,
    maybe: Option<u64>,
    tail: u64,
}

#[test]
fn integer_widths() {
    let values = (0..=19)
        .flat_map(|exponent| {
            let value = 10u64.pow(exponent);
            [value - 1, value, value + 1]
        })
        .chain([4_321, 87_654_321, u64::MAX]);
    for value in values {
        let other = u64::MAX - value;
        let message = Widths {
            head: value,
            maybe: Some(other),
            tail: value,
        };
        let expected = format!(r#"{{"head":{value},"maybe":{other},"tail":{value}}}"#);
        assert_eq!(
            writing::TryEncode::try_encode(&message).expect("encode"),
            expected.as_bytes()
        );
        assert_eq!(
            writing::TrySize::try_size(&message).expect("size"),
            expected.len()
        );
        assert_eq!(
            writing::TryEncode::try_encode(&Number { value }).expect("encode"),
            format!(r#"{{"value":{value}}}"#).as_bytes()
        );
    }
}

#[sark_json::json(encode)]
struct Signed {
    head: i64,
    maybe: Option<i64>,
    tail: i64,
}

#[test]
fn signed_widths() {
    let values = (0..=18)
        .flat_map(|exponent| {
            let value = 10i64.pow(exponent);
            [value - 1, value, value + 1]
        })
        .chain([i64::MAX]);
    for value in values {
        let other = i64::MIN + value;
        let message = Signed {
            head: -value,
            maybe: Some(other),
            tail: value,
        };
        let expected = format!(r#"{{"head":{},"maybe":{other},"tail":{value}}}"#, -value);
        assert_eq!(
            writing::TryEncode::try_encode(&message).expect("encode"),
            expected.as_bytes()
        );
        assert_eq!(
            writing::TrySize::try_size(&message).expect("size"),
            expected.len()
        );
    }
}

#[test]
fn integer_leading_zero() {
    assert!(matches!(
        <Number as parsing::Request>::decode(br#"{"value":01}"#),
        Err(parsing::Error::Parse(sark_json::Error::Invalid))
    ));
    let zero =
        <Number as parsing::Request>::decode(br#"{"value":0}"#).expect("zero integer must decode");
    assert_eq!(zero.value, 0);
}
