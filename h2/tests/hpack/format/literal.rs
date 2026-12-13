use std::num::NonZero;

use crate::common::{
    capacity::Fragments,
    hpack::{Fields, bound::Literal},
    protocol::{
        Session,
        rules::{Declared, Stable},
    },
};
use sark_core::http::field::metadata::{
    block::{self, Plan},
    map::record::Entry,
    strings::Encoding,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        config::{Config, Validated},
        machine::Connection,
    },
    stream::Id,
};

fn request<'a>(path: &'a [u8], host: &'a [u8], extra: &'a [u8]) -> [Entry<'a>; 5] {
    [
        Entry::new(b":method", b"GET"),
        Entry::new(b":scheme", b"http"),
        Entry::new(b":path", path),
        Entry::new(b":authority", host),
        Entry::new(b"x-name", extra),
    ]
}

fn literals(fields: &[Entry<'_>], encoding: Encoding) -> Vec<u8> {
    let mut block = Vec::new();
    for field in fields {
        block.extend(
            Literal(*field)
                .try_encode(false, encoding)
                .expect("literal field"),
        );
    }
    block
}

fn is_path_open(block: &[u8], chunk: Option<NonZero<usize>>) -> bool {
    let mut conn: Connection<Plan, Stable> = Validated::new(Config::default())
        .expect("configuration")
        .open()
        .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let chunk = chunk.unwrap_or(NonZero::new(block.len()).expect("block"));
    for wire in Fragments::new(Id::FIRST_CLIENT, Boundary::End, block)
        .try_split(chunk)
        .expect("frames")
    {
        let _ = conn.ingress().ingest(&wire).expect("header block");
    }
    let opened = conn.state().streams().get(Id::FIRST_CLIENT).is_some();
    assert_eq!(conn.next_event().is_some(), opened);
    opened
}

fn is_user_open(block: &[u8], chunk: Option<NonZero<usize>>) -> bool {
    let mut conn: Connection<Plan, Declared> = Validated::new(Config::default())
        .expect("configuration")
        .open()
        .expect("connection");
    Session::new(&mut conn).try_prime().expect("preface");
    let chunk = chunk.unwrap_or(NonZero::new(block.len()).expect("block"));
    for wire in Fragments::new(Id::FIRST_CLIENT, Boundary::End, block)
        .try_split(chunk)
        .expect("frames")
    {
        let _ = conn.ingress().ingest(&wire).expect("header block");
    }
    let opened = conn.state().streams().get(Id::FIRST_CLIENT).is_some();
    assert_eq!(conn.next_event().is_some(), opened);
    opened
}

fn is_text(value: &[u8]) -> bool {
    let mut scan = block::Value::new();
    for &byte in value {
        scan.push(byte);
    }
    scan.is_valid()
}

fn is_target(value: &[u8]) -> bool {
    matches!(value, [b'/', rest @ ..] if rest.iter().all(|byte| {
        byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(byte)
    }))
}

const SPLITS: [Option<NonZero<usize>>; 3] = [None, NonZero::new(1), NonZero::new(3)];

#[test]
fn admits_literal_values() {
    for chunk in SPLITS {
        for path in [&b"/"[..], b"/a", b"/a?q=1&b=%20", b"/a/b?x"] {
            let block = Fields::new(&request(path, b"x", b"a b\tc"))
                .try_never()
                .expect("literal block");
            assert!(is_path_open(&block, chunk), "{path:?}");
            assert!(is_user_open(&block, chunk), "{path:?}");
        }
    }
}

#[test]
fn rejects_literal_path() {
    for chunk in SPLITS {
        for path in [
            &b"/a\x01b"[..],
            b"/a b",
            b"/a ",
            b"/a\t",
            b"/a\tb",
            b"/a\x7f",
            b"/a\x80",
            b"/\0",
            b" /a",
            b"\t/a",
            b"\x01",
            b"/a?q=\x01",
            b"/a?q=1 ",
            b"/a?q=1\x7f",
            b"/a?\x00=1",
            b"/a?q=1&b=\n",
            b"/a%2",
            b"/a?q=%zz",
            b"",
        ] {
            let block = Fields::new(&request(path, b"x", b"a"))
                .try_never()
                .expect("literal block");
            assert!(!is_path_open(&block, chunk), "{path:?}");
            assert!(!is_user_open(&block, chunk), "{path:?}");
        }
    }
}

#[test]
fn rejects_literal_text() {
    for chunk in SPLITS {
        for value in [
            &b"\0"[..],
            b"a\x01b",
            b"a\x7f",
            b" a",
            b"\ta",
            b"a ",
            b"a\t",
            b"a\nb",
            b"a\rb",
            b" ",
        ] {
            let block = Fields::new(&request(b"/a?q=1", b"x", value))
                .try_never()
                .expect("literal block");
            assert!(!is_path_open(&block, chunk), "{value:?}");
            assert!(!is_user_open(&block, chunk), "{value:?}");
            let block = Fields::new(&request(b"/a?q=1", value, b"a"))
                .try_never()
                .expect("literal block");
            assert!(!is_path_open(&block, chunk), "{value:?}");
            assert!(!is_user_open(&block, chunk), "{value:?}");
        }
    }
}

#[test]
fn path_bytes_match_grammar() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for path in [[byte, b'a', b'a'], [b'/', byte, b'a'], [b'/', b'a', byte]] {
                let block = literals(&request(&path, b"x", b"a"), encoding);
                let expect = is_target(&path);
                assert!(is_text(&path) || !expect);
                for chunk in [None, NonZero::new(1)] {
                    assert_eq!(is_path_open(&block, chunk), expect, "{path:?}");
                    assert_eq!(is_user_open(&block, chunk), expect, "{path:?}");
                }
            }
        }
    }
}

#[test]
fn value_bytes_match_text() {
    for encoding in [Encoding::Plain, Encoding::Huffman] {
        for byte in 0..=u8::MAX {
            for value in [[byte, b'a', b'a'], [b'a', byte, b'a'], [b'a', b'a', byte]] {
                let expect = is_text(&value);
                let tagged = literals(&request(b"/a", b"x", &value), encoding);
                let [method, scheme, path, host, _] = request(b"/a", b"x", b"a");
                let other = Entry::new(b"x-other", &value);
                let dropped = literals(&[method, scheme, path, host, other], encoding);
                let named = literals(&request(b"/a", &value, b"a"), encoding);
                for chunk in [None, NonZero::new(1)] {
                    assert_eq!(is_path_open(&tagged, chunk), expect, "{value:?}");
                    assert_eq!(is_user_open(&tagged, chunk), expect, "{value:?}");
                    assert_eq!(is_path_open(&dropped, chunk), expect, "{value:?}");
                    assert_eq!(is_user_open(&dropped, chunk), expect, "{value:?}");
                    assert!(expect || !is_path_open(&named, chunk), "{value:?}");
                    assert!(expect || !is_user_open(&named, chunk), "{value:?}");
                }
            }
        }
    }
}
