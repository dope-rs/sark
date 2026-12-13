use crate::common::json::{
    Bytes as _,
    members::OwnedItem,
    nested::Node,
    schema::{
        FIELD_VALUES, Inline, MISSING_FIELDS, NON_STRING_FIELDS, NULL_CHILDREN, NULL_FLAG, Renamed,
        SIGNED_INVALID, SIGNED_VALUES, Scalars, Signed,
    },
    segment::DecoderExt as _,
};
use o3::buffer::storage::Shared;
use sark_core::json::{
    Error,
    parsing::{self, Decode, Request},
    segment::Decoder,
};
use std::{num::NonZero, ops::ControlFlow, task::Poll};

#[test]
fn signed_fields() {
    for (input, expected) in SIGNED_VALUES {
        let value = <Signed as Request>::decode(input).expect("signed request");
        assert_eq!((value.price, value.quantity), expected);
        let mut decoder =
            Decoder::<Signed>::new(input.segments().map(|s| s.expect("owner"))).expect("decoder");
        assert!(matches!(
            decoder.poll(NonZero::<usize>::MAX, ControlFlow::Break(())),
            Poll::Ready(Ok(ControlFlow::Break(((), value)))) if (value.price, value.quantity) == expected,
        ));
    }
    for input in SIGNED_INVALID {
        assert!(matches!(
            <Signed as Request>::decode(input),
            Err(parsing::Error::Parse(Error::Invalid)),
        ));
        let mut decoder =
            Decoder::<Signed>::new(input.segments().map(|s| s.expect("owner"))).expect("decoder");
        let result = decoder.finish(NonZero::<usize>::MAX);
        assert!(matches!(result, Err(parsing::Error::Parse(Error::Invalid))));
    }
}

#[test]
fn field_null_presence() {
    for (input, expected) in FIELD_VALUES {
        let value = <Scalars as Decode>::decode(Shared::try_copy(input).expect("input owner"))
            .expect("field projection");
        assert_eq!(value.value, expected);
        assert_eq!(value.token.as_slice(), b"null");
    }
}

#[test]
fn inline_tokens() {
    let input = r#"{"name":"éa"}"#.as_bytes();
    let view = <Inline as Request>::decode(input).expect("plain request");
    assert_eq!(view.name.as_slice(), "éa".as_bytes());
    let item = Decoder::<Inline>::new(input.segments().map(|s| s.expect("owner")))
        .expect("decoder")
        .finish(NonZero::<usize>::MIN)
        .expect("field");
    assert_eq!(item.name.as_slice(), view.name.as_slice());

    let escaped = br#"{"name":"\n"}"#;
    assert!(matches!(
        <Inline as Request>::decode(escaped),
        Err(parsing::Error::Parse(Error::Invalid))
    ));
    assert!(matches!(
        <Inline as Decode>::decode_ref(escaped),
        Err(parsing::Error::Parse(Error::Invalid))
    ));
    let long = br#"{"name":"abcd"}"#;
    for split in [true, false] {
        let mut decoder = if split {
            long.try_split::<Inline>(1).expect("one token chunk")
        } else {
            Decoder::new(long.segments().map(|s| s.expect("owner"))).expect("split token")
        };
        assert!(matches!(
            decoder.finish(NonZero::<usize>::MIN),
            Err(parsing::Error::Parse(Error::Token(error)))
                if error.into_parts() == (NonZero::<usize>::MIN, 0)
        ));
    }
}

fn required<T: Decode>(field: &str, null: &[u8]) {
    assert!(matches!(
        T::decode(Shared::try_copy(MISSING_FIELDS).expect("owner")),
        Err(parsing::Error::Missing(name)) if name == field
    ));
    assert!(matches!(
        T::decode(Shared::try_copy(null).expect("owner")),
        Err(parsing::Error::Parse(Error::Invalid)),
    ));
}

#[test]
fn field_errors() {
    required::<Scalars>("flag", NULL_FLAG);
    required::<Node>("children", NULL_CHILDREN);
    for input in [
        br#"{"value":-0,"flag":true,"token":null}"#.as_slice(),
        br#"{"value":-1,"flag":true,"token":null}"#,
    ] {
        assert!(matches!(
            <Scalars as Decode>::decode(Shared::try_copy(input).expect("input owner")),
            Err(parsing::Error::Parse(Error::Invalid)),
        ));
    }
}

fn non_strings<T: Request + Decode>() {
    for input in NON_STRING_FIELDS {
        assert!(matches!(
            <T as Request>::decode(input),
            Err(parsing::Error::Parse(Error::Invalid)),
        ));
        assert!(matches!(
            <T as Decode>::decode(Shared::try_copy(input).expect("owner")),
            Err(parsing::Error::Parse(Error::Invalid)),
        ));
    }
}

#[test]
fn rejects_non_strings() {
    non_strings::<OwnedItem>();
    non_strings::<Renamed>();
}
