pub mod common;
use o3::buffer::storage::Shared;
use sark_json::writing::{TryEncode, TrySize};

use crate::common::values::*;

#[test]
fn partial_members() {
    use crate::common::members::Price;
    use o3::buffer::{storage::inline::Bytes, write::raw::Slice};

    let price = Price {
        price: 12,
        quantity: 3,
    };
    let head = br#"{"price":"#.as_slice();
    let next = br#","quantity":"#.as_slice();
    let mut inline = Bytes::<{ br#"{"price":12"#.len() }>::new();
    let (required, room) = price
        .try_write(&mut inline)
        .err()
        .expect("short inline")
        .into_parts();
    assert_eq!((required.get(), room), (next.len(), 0));
    assert_eq!(inline.as_ref(), br#"{"price":12"#);

    let mut output = [0; 16];
    for (room, prefix, missing, left) in [
        (head.len() + 1, head, 2, 1),
        (head.len() + 3, br#"{"price":12"#.as_slice(), next.len(), 1),
    ] {
        let mut sink = Slice::new(&mut output[..room]);
        let (required, space) = price
            .try_write(&mut sink)
            .err()
            .expect("short slice")
            .into_parts();
        assert_eq!((required.get(), space), (missing, left));
        assert_eq!(sink.as_ref(), prefix);
    }
}

fn wire(value: &(impl TryEncode + TrySize), expected: &[u8]) {
    assert_eq!(value.try_encode().expect("encode"), expected);
}

#[test]
fn member_values() {
    let item = Item {
        score: f64::INFINITY,
        error: sark_json::Token::default().into(),
    };
    wire(&item, br#"{"score":null,"error":""}"#);

    let value = BorrowedText {
        value: sark_json::Text::from("driver-owned"),
        raw: sark_json::Raw::try_from(sark_json::Text::from(RAW_TEXT)).expect("raw"),
    };
    wire(
        &value,
        r#"{"value":"driver-owned","raw":{"é":["한","\uD83D\uDE00"]}}"#.as_bytes(),
    );

    let shared = Shared::try_copy(b"a\"b").expect("optional owned text fixture");
    let raw = Shared::try_copy(b"17").expect("optional raw fixture");
    let plain = Shared::try_copy(b"plain").expect("optional plain fixture");
    let retained = shared.try_clone().expect("optional retained text fixture");
    let present = Sparse {
        count: Some(7),
        delta: Some(-3),
        score: Some(1.25),
        ok: Some(true),
        text: Text {
            name: Some(String::from("x\"y")),
            shared: Some(sark_json::Text::try_new(shared).expect("text")),
            retained: Some(sark_json::Text::try_new(retained).expect("text")),
            raw: Some(sark_json::Raw::try_new(raw).expect("raw")),
            plain: Some(sark_json::Plain::try_new(plain).expect("plain")),
        },
    };
    wire(
        &present,
        br#"{"count":7,"delta":-3,"score":1.25,"ok":true,"text":{"name":"x\"y","shared":"a\"b","retained":"a\"b","raw":17,"plain":"plain"}}"#
    );

    wire(
        &Sparse::default(),
        br#"{"count":null,"delta":null,"score":null,"ok":null,"text":{"name":null,"shared":null,"retained":null,"raw":null,"plain":null}}"#
    );
}
