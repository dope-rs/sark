pub mod common;
use common::{
    encode::SPELLING,
    nested::{Empty, Stock},
};
use o3::buffer::{storage, write};
use sark_http::payload::response::{Encoded, encoded};
use sark_json::{
    Plain, parsing,
    writing::{Body, PreparedText, TryEncode, TrySize, Write as _},
};
use std::num::NonZero;

fn check(out: &mut Vec<u8>, value: &str, expected: &[u8]) {
    out.clear();
    assert!(out.put_str(value).is_ok());
    assert_eq!(out.as_slice(), expected);
    assert_eq!(value.try_size().expect("size"), out.len());
}

#[test]
fn escapes_each_offset() {
    let mut out = Vec::new();
    let mut direct = Vec::new();
    for len in 0..=40usize {
        let plain = &"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN"[..len];
        let mut expected = format!("\"{plain}\"");
        check(&mut out, plain, expected.as_bytes());
        let admitted = Plain::try_new(plain.as_bytes()).expect("plain");
        direct.clear();
        assert!(direct.put_plain(&admitted).is_ok());
        assert_eq!(direct, out);
        let mut value = plain.to_owned();
        for at in 0..len {
            let original = &plain[at..=at];
            for (stop, escape) in [("\"", "\\\""), ("\\", "\\\\"), ("\u{1f}", "\\u001f")] {
                value.replace_range(at..=at, stop);
                expected.replace_range(at + 1..=at + 1, escape);
                check(&mut out, &value, expected.as_bytes());
                expected.replace_range(at + 1..=at + escape.len(), original);
            }
            value.replace_range(at..=at, original);
        }
    }

    check(
        &mut out,
        "\0\u{8}\u{c}\n\r\t\"\\\u{1f}é",
        r#""\u0000\b\f\n\r\t\"\\\u001fé""#.as_bytes(),
    );
    let all: String = (0u8..=0x1f).map(char::from).collect();
    for (pos, spelling) in (0..0x1f).zip(SPELLING) {
        check(
            &mut out,
            &all[pos..=pos],
            format!("\"{spelling}\"").as_bytes(),
        );
    }
    check(
        &mut out,
        &all,
        format!("\"{}\"", SPELLING.concat()).as_bytes(),
    );

    for value in [
        "\u{7f}",
        "\u{80}",
        "\u{a0}",
        "\u{2028}",
        "\u{fffd}",
        "\u{10ffff}",
        "a\u{7f}b",
        "é\u{1f}漢",
    ] {
        let expected = value.replace('\u{1f}', "\\u001f");
        check(&mut out, value, format!("\"{expected}\"").as_bytes());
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
