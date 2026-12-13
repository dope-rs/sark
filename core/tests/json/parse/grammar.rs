use crate::common::json::{
    Bytes as _,
    decode::{self, General, Selective},
    segment::DecoderExt as _,
};
use sark_core::json::{
    Error,
    parsing::{self, Request},
    segment::Decoder,
};
use std::num::NonZero;

#[test]
fn raw_value_spans() {
    for &(input, expected) in decode::RAW {
        let borrowed = <General as Request>::decode(input).expect("raw value");
        assert_eq!(borrowed.number, expected);
        assert!(borrowed.number.as_slice().is_within(input));
        let mut decoder =
            Decoder::<General>::new(input.segments().map(|s| s.expect("owner"))).expect("decoder");
        let value = decoder.finish(NonZero::<usize>::MIN).expect("decode");
        assert_eq!(value.number.as_slice(), expected);
    }
}

#[test]
fn validate_ignored_values() {
    for &input in decode::INVALID {
        assert!(matches!(
            <Selective as Request>::decode(input),
            Err(parsing::Error::Parse(Error::Invalid))
        ));
        let mut decoder = Decoder::<Selective>::new(input.segments().map(|s| s.expect("owner")))
            .expect("decoder");
        assert!(matches!(
            decoder.finish(NonZero::<usize>::MIN),
            Err(parsing::Error::Parse(Error::Invalid))
        ));
    }
}

#[test]
fn unicode_segments() {
    let borrowed = <decode::Strings as Request>::decode(decode::UNICODE).expect("request");
    assert_eq!(borrowed.values[0].as_slice(), decode::DECODED);
    let mut decoder =
        Decoder::<decode::Strings>::new(decode::UNICODE.segments().map(|s| s.expect("owner")))
            .expect("decoder");
    let value = decoder.finish(NonZero::<usize>::MIN).expect("unicode");
    assert_eq!(value.values[0].as_slice(), decode::DECODED);
    assert_eq!(value.values[1].as_slice(), b"plain");
}
