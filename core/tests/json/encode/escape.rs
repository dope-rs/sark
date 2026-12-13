use crate::common::json::{
    encode::SPELLING,
    nested::{Empty, Stock},
};
use o3::buffer::{storage, write};
use sark_core::http::payload::response::{Encoded, encoded};
use sark_core::json::{
    Plain, parsing,
    writing::{Body, PreparedText, TryEncode, TrySize, Write as _},
};
use std::num::NonZero;

fn check(out: &mut Vec<u8>, value: &str, expected: &[&str]) {
    out.clear();
    assert!(out.put_str(value).is_ok());
    let mut rest = out.strip_prefix(b"\"").expect("opening quote");
    for part in expected {
        let (written, tail) = rest.split_at(part.len());
        assert_eq!(written, part.as_bytes(), "{value:?}");
        rest = tail;
    }
    assert_eq!(rest, b"\"");
    assert_eq!(value.try_size().expect("size"), out.len());
}

#[test]
fn escapes_each_offset() {
    const ASCII: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN";
    let mut value = ASCII.to_owned();
    let mut out = Vec::new();
    let mut direct = Vec::new();
    for len in 0..=ASCII.len() {
        let plain = &ASCII[..len];
        check(&mut out, plain, &[plain]);
        let admitted = Plain::try_new(plain.as_bytes()).expect("plain");
        direct.clear();
        assert!(direct.put_plain(&admitted).is_ok());
        assert_eq!(direct, out);
        for at in 0..len {
            let (prefix, rest) = plain.split_at(at);
            let (original, suffix) = rest.split_at(1);
            for (stop, escape) in [("\"", "\\\""), ("\\", "\\\\"), ("\u{1f}", "\\u001f")] {
                value.replace_range(at..=at, stop);
                check(&mut out, &value[..len], &[prefix, escape, suffix]);
            }
            value.replace_range(at..=at, original);
        }
    }

    check(
        &mut out,
        "\0\u{8}\u{c}\n\r\t\"\\\u{1f}é",
        &[r#"\u0000\b\f\n\r\t\"\\\u001fé"#],
    );
    let all: String = (0u8..=0x1f).map(char::from).collect();
    for (pos, spelling) in (0..0x1f).zip(SPELLING) {
        check(&mut out, &all[pos..=pos], &[spelling]);
    }
    check(&mut out, &all, &SPELLING);

    for value in [
        "\u{7f}",
        "\u{80}",
        "\u{a0}",
        "\u{2028}",
        "\u{fffd}",
        "\u{10ffff}",
        "a\u{7f}b",
    ] {
        check(&mut out, value, &[value]);
    }
    check(&mut out, "é\u{1f}漢", &[r"é\u001f漢"]);
}

#[test]
fn writes_prepared_string() {
    for (input, expected) in [
        ("café", "\"café\""),
        ("prefix\n\"tail", "\"prefix\\n\\\"tail\""),
    ] {
        let text = PreparedText::try_from(input).expect("exact string size");
        assert_eq!(text.try_size().expect("cached size"), expected.len());
        assert_eq!(
            text.try_encode().expect("encode string"),
            expected.as_bytes()
        );
    }
}

#[test]
fn preserves_prefix() {
    for (value, len, error, prefix) in [
        ("abc", 3, (3, 2), b"".as_slice()),
        ("abcd\n", 6, (2, 1), b"\"abcd"),
    ] {
        let mut output = [b'!'; 6];
        let mut sink = write::raw::Slice::new(&mut output[..len]);
        let (need, room) = sink.put_str(value).err().expect("too short").into_parts();
        assert_eq!((need.get(), room), error);
        assert_eq!(sink.as_ref(), prefix);
        assert!(output[prefix.len()..len].iter().all(|&b| b == b'!'));
    }
}

#[test]
fn short_close() {
    const PREFIX: &[u8] = br#"{"price":1,"quantity":2,"active":true"#;
    let stock = Stock {
        price: 1,
        quantity: 2,
        active: true,
    };
    let mut output = [0; PREFIX.len()];
    let mut sink = write::raw::Slice::new(&mut output);
    assert_eq!(
        stock.try_write(&mut sink),
        Err(write::consume::Error::empty(NonZero::<usize>::MIN))
    );
    assert_eq!(sink.as_ref(), PREFIX);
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
    use encoded::Prepared as _;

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
