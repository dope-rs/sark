pub mod common;

use std::fmt::Display;

use common::{
    decode::Number,
    encode::{Signed, Widths},
};
use sark_json::{
    parsing,
    writing::{TryEncode, TrySize},
};

#[test]
fn direct_codegen() {
    let message = <Number as parsing::Decode>::decode_ref(br#"{"value":7}"#)
        .expect("the literal message must decode");
    assert_eq!(message.value, 7);
    assert_eq!(message.try_encode().expect("encode"), br#"{"value":7}"#);
}

fn check<T: Display>(message: impl TryEncode + TrySize, head: T, other: T, tail: T) {
    let expected = format!(r#"{{"head":{head},"maybe":{other},"tail":{tail}}}"#);
    assert_eq!(message.try_encode().expect("encode"), expected.as_bytes());
    assert_eq!(message.try_size().expect("size"), expected.len());
}

#[test]
fn integer_widths() {
    for value in Widths::cases().chain([4_321, 87_654_321]) {
        let other = u64::MAX - value;
        let message = Widths {
            head: value,
            maybe: Some(other),
            tail: value,
        };
        check(message, value, other, value);
        assert_eq!(
            Number { value }.try_encode().expect("encode"),
            format!(r#"{{"value":{value}}}"#).as_bytes()
        );
    }
    for value in Signed::cases() {
        let other = i64::MIN + value;
        let head = -value;
        let message = Signed {
            head,
            maybe: Some(other),
            tail: value,
        };
        check(message, head, other, value);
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
