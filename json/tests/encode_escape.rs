use crate::common::nested::Empty;
pub mod common;
use o3::buffer::{storage, write};
use sark_http::payload::response::{Encoded, encoded};
use sark_json::{
    Plain, parsing,
    writing::{Body, PreparedText, TryEncode, TrySize, Write as _},
};
use std::num::NonZero;

use crate::common::encode::*;

#[test]
fn escapes_adjacent() {
    let (value, expected) = ADJACENT;
    let mut out = Vec::new();
    assert!(out.put_str(value).is_ok());
    assert_eq!(out, expected);
    assert_eq!(value.try_size().expect("size"), out.len());
}

#[test]
fn escapes_each_offset() {
    for len in 0..=40usize {
        let plain = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN"[..len].to_owned();
        let mut out = Vec::new();
        assert!(out.put_str(plain.as_str()).is_ok());
        assert_eq!(out, format!("\"{plain}\"").as_bytes());
        let admitted = Plain::try_new(plain.as_bytes())
            .map_err(|error| error.discard())
            .expect("plain");
        let mut direct = Vec::new();
        assert!(direct.put_plain(&admitted).is_ok());
        assert_eq!(direct, out);
        for at in 0..len {
            for (stop, escape) in [("\"", "\\\""), ("\\", "\\\\"), ("\u{1f}", "\\u001f")] {
                let mut value = plain.clone();
                value.replace_range(at..=at, stop);
                let mut expected = plain.clone();
                expected.replace_range(at..=at, escape);
                let mut out = Vec::new();
                assert!(out.put_str(value.as_str()).is_ok());
                assert_eq!(out, format!("\"{expected}\"").as_bytes());
                assert_eq!(value.as_str().try_size().expect("size"), out.len());
            }
        }
    }
}

#[test]
fn writes_prepared_string() {
    for (input, expected) in [
        ("café", "\"café\""),
        ("prefix\n\"tail", "\"prefix\\n\\\"tail\""),
    ] {
        let text = PreparedText::try_from(input).expect("exact string size");
        assert_eq!(text.try_size().expect("cached size"), expected.len());
        assert_eq!(text.try_encode().expect("encode string"), expected.as_bytes());
    }
}

#[test]
fn preserves_prefix() {
    let mut output = [0; 6];
    let mut sink = write::raw::Slice::new(&mut output);
    let Err(error) = sink.put_str("abcd\n") else {
        panic!("the escape exceeds the remaining destination");
    };
    let (required, room) = error.into_parts();
    assert_eq!((required.get(), room), (2, 1));
    assert_eq!(&output[..5], b"\"abcd");
}

#[test]
fn rejects_overflow() {
    assert_eq!(
        Encoded::<true>
            .write(Body::new(0u64), write::raw::Slice::new(&mut []))
            .err(),
        Some(storage::BuildError::Build(write::consume::Error::new(
            NonZero::<usize>::MIN,
            0
        )))
    );
}

#[test]
fn empty_view_exact() {
    let value = <Empty as parsing::Request>::decode(b"{}").expect("decode empty JSON object");
    let body = Body::new(value);
    use encoded::raw::Prepared as _;

    let (len, body) = encoded::Source::<true>::try_prepare(body)
        .unwrap_or_else(|_| panic!("size"))
        .into_parts();
    assert_eq!(len, 2);
    let mut bytes = [0; 2];
    Encoded::<true>
        .write(body, write::raw::Slice::new(&mut bytes))
        .expect("write exact empty JSON object");
    assert_eq!(&bytes, b"{}");
}
