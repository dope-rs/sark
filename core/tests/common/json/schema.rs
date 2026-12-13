use core::{option, primitive};

use o3::buffer::storage::Shared;
use sark_core::json::Token;

#[sark_core::json]
pub struct Scalars {
    pub value: option::Option<u64>,
    pub flag: primitive::bool,
    #[field(raw)]
    pub token: Token<8>,
}

#[sark_core::json]
pub struct Inline {
    #[field(plain)]
    pub name: Token<3>,
}

#[sark_core::json]
pub struct Signed {
    pub name: Shared,
    pub price: i64,
    pub quantity: i64,
}

pub const SIGNED_VALUES: [(&[u8], (i64, i64)); 2] = [
    (
        br#"{"name":"item","price":-9223372036854775808,"quantity":9223372036854775807}"#,
        (i64::MIN, i64::MAX),
    ),
    (br#"{"name":"item","price":-0,"quantity":-1}"#, (0, -1)),
];
pub const SIGNED_INVALID: [&[u8]; 3] = [
    br#"{"name":"item","price":9223372036854775808,"quantity":0}"#,
    br#"{"name":"item","price":-9223372036854775809,"quantity":0}"#,
    br#"{"name":"item","price":-1.5,"quantity":0}"#,
];

#[sark_core::json]
pub struct NullableText {
    pub name: option::Option<Shared>,
}

pub const NULL_TEXT_DUPLICATE: &[u8] = br#"{"name":null,"name":{"ignored":[true]}}"#;

pub const FIELD_VALUES: [(&[u8], option::Option<u64>); 3] = [
    (br#"{"flag":true,"token":null}"#, option::Option::None),
    (
        br#"{"value":null,"flag":true,"token":null}"#,
        option::Option::None,
    ),
    (
        br#"{"value":7,"flag":true,"token":null}"#,
        option::Option::Some(7),
    ),
];
pub const MISSING_FIELDS: &[u8] = b"{}";
pub const NULL_FLAG: &[u8] = br#"{"flag":null,"token":null}"#;
pub const NULL_CHILDREN: &[u8] = br#"{"children":null}"#;
pub const SAME_LENGTH_NAMES: &[u8] =
    br#"{"\u0076alue":7,"extra":[true],"\u0074oken":[1],"value":false,"flag":true}"#;
pub const INVALID_IGNORED_VALUES: [&[u8]; 2] = [
    br#"{"\u0076alue":7,"\u0076alue":[1,],"token":[1],"flag":true}"#,
    br#"{"\u0076alue":7,"extra":[1,],"token":[1],"flag":true}"#,
];

#[sark_core::json]
pub struct Option {
    pub value: option::Option<u64>,
}

#[sark_core::json(ordered)]
pub struct Ordered {
    pub value: option::Option<u64>,
}

#[sark_core::json(ordered, exact)]
pub struct Exact {
    pub value: u64,
}

#[sark_core::json(ordered, plain)]
pub struct Sequence {
    #[field(seq)]
    pub values: Vec<Shared>,
}

#[sark_core::json]
pub struct RawSequence {
    #[field(seq, raw)]
    pub values: Vec<Shared>,
}

pub const SEQUENCE: &[u8] = br#"{"values":["a","b","c","d","e","f","g","h","i"]}"#;
pub const PLAIN_SEQUENCE_ESCAPED: &[u8] = br#"{"values":["a\nb"]}"#;
pub const RAW_SEQUENCE: &[u8] = br#"{"values":["a\nb",17,{"nested":[true,null]}]}"#;

#[sark_core::json]
pub struct Escaped {
    #[field(name = "quote\"slash\\line\n\u{1f}")]
    pub __sark_json_marker: u64,
}

#[sark_core::json]
pub struct Renamed {
    #[field(seq, name = "wire-values")]
    pub values: Vec<Shared>,
}

pub const NON_STRING_FIELDS: [&[u8]; 5] = [
    br#"{"name":123,"tags":[],"wire-values":[123]}"#,
    br#"{"name":true,"tags":[],"wire-values":[true]}"#,
    br#"{"name":null,"tags":[],"wire-values":[null]}"#,
    br#"{"name":[],"tags":[],"wire-values":[[]]}"#,
    br#"{"name":{},"tags":[],"wire-values":[{}]}"#,
];
