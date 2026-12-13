pub mod common;

use std::{convert::Infallible, ops};

use common::head::{self, Request as _, method};
use common::{QUERY_BYTES, QUERY_FIELDS};
use dope_test::alloc::Tracker;
use sark_http::{
    field::{self, text::IntError},
    h1::{
        head::line::{Delimiter, Literal, Prefix, Request, Version, error},
        target,
    },
    method::{Error, Known, Method},
    request::{RangeError, query, query::Entries},
    uri::path,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn parses_complete_line() {
    let ignored =
        b"GET /%2f?q=?? HTTP/1.1\r\nX-Ignored: %zz#????????????????????????????????\xff\r\n\r\n";
    for (raw, target, path, query, suffix) in [
        (
            b"GET /items?ignored=yes HTTP/1.1\r\nHost: example\r\n\r\n".as_slice(),
            b"/items?ignored=yes".as_slice(),
            b"/items".as_slice(),
            b"ignored=yes".as_slice(),
            b"Host: example\r\n\r\n".as_slice(),
        ),
        (ignored, b"/%2f?q=??", b"/%2f", b"q=??", &ignored[24..]),
    ] {
        let line = Request::parse(raw).expect("line").expect("complete");
        assert_eq!(line.method(), b"GET");
        assert_eq!(line.target(), target);
        assert_eq!(line.path(), Some(path));
        assert_eq!(line.query().expect("query").as_bytes(), query);
        assert_eq!(line.version(), Version::Eleven);
        assert_eq!(&raw[line.end()..], suffix);
    }
}

#[test]
fn rereads_signed_query() {
    let wire = b"GET /?n=-9223372036854775808 HTTP/1.1\r\n";
    for cut in [8, 9, 16] {
        let mut signed = head::Signed::<1>::default();
        assert!(matches!(
            Request::try_route(&wire[..cut], Known::ALL, Some(&mut signed)),
            Ok(None)
        ));
    }
    let mut signed = head::Signed::<1>::default();
    Request::try_route(wire.as_slice(), Known::ALL, Some(&mut signed))
        .expect("valid line")
        .expect("complete line");
    assert_eq!(signed.0, Some(i64::MIN));
}

#[test]
fn exact_suffixes() {
    for (path, plain, query, capture) in [
        (
            "/pipeline",
            b"GET /pipeline HTTP/1.1\r\nHost: a\r\n\r\n".as_slice(),
            b"GET /pipeline?n=-42 HTTP/1.0\r\n\r\n".as_slice(),
            Some(-42),
        ),
        (
            "/a/b",
            b"GET /a/b HTTP/1.1\r\n\r\n",
            b"GET /a/b?x=1 HTTP/1.1\r\n\r\n",
            None,
        ),
    ] {
        let route = Literal::new(path).expect("literal");
        let prefix = Prefix::new(plain).expect("method");
        let prefix = if capture.is_none() {
            let other = Literal::new("/b/a").expect("other literal");
            prefix.delimiter(other).err().expect("literal mismatch")
        } else {
            prefix
        };
        let Ok(Delimiter::Space(proof)) = prefix.delimiter(route) else {
            panic!("expected space");
        };
        let line = proof.matched().expect("complete line");
        let whole = Request::parse(plain).expect("line").expect("complete");
        assert_eq!(line.target(), path.as_bytes());
        assert_eq!(line.target(), whole.target());
        assert_eq!(line.end(), whole.end());
        assert_eq!(line.path(), Some(path.as_bytes()));
        assert!(line.query().is_none());
        assert_eq!(line.version(), Version::Eleven);
        assert_eq!(line.matched(), Some(Known::Get));

        let prefix = Prefix::new(query).expect("method");
        let Ok(Delimiter::Query(proof)) = prefix.delimiter(route) else {
            panic!("expected query");
        };
        let line = if let Some(expected) = capture {
            assert_eq!(&plain[line.end()..], b"Host: a\r\n\r\n");
            let mut signed = head::Signed::<1>::default();
            let line = proof.queried(Some(&mut signed)).expect("complete query");
            assert_eq!(signed.0, Some(expected));
            assert_eq!(line.query().expect("query").as_bytes(), b"n=-42");
            line
        } else {
            proof.queried::<Infallible>(None).expect("complete query")
        };
        let whole = Request::parse(query).expect("line").expect("complete");
        assert_eq!(line.target(), whole.target());
        assert_eq!(line.path(), whole.path());
        assert_eq!(line.version(), whole.version());
        assert_eq!(line.end(), whole.end());
    }
}

#[test]
fn rejects_bad_suffixes() {
    let route = Literal::new("/pipeline").expect("literal");
    let mut signed = head::Signed::<1>::default();
    for wire in [
        b"GET /pipelineX HTTP/1.1\r\n".as_slice(),
        b"GET /pipeline HTTP/1.1\r",
        b"GET /pipeline HTTP/2.0\r\n",
        b"GET /pipeline?n=1",
        b"GET /pipeline?n=\x01 HTTP/1.1\r\n",
        b"GET /pipe",
        b"GET /pipelin\xff HTTP/1.1\r\n",
    ] {
        let line = match Prefix::new(wire).expect("method").delimiter(route) {
            Ok(Delimiter::Space(proof)) => proof.matched(),
            Ok(Delimiter::Query(proof)) => proof.queried(Some(&mut signed)),
            Err(_) => None,
        };
        assert!(line.is_none());
    }
    assert!(Prefix::new(b"G\xffT /pipeline HTTP/1.1\r\n").is_none());
    for path in ["", "plain", "/a b", "/a?b", "/a\r\nb"] {
        assert!(Literal::new(path).is_none());
    }
}

#[test]
fn resumes_name_escape() {
    let mut signed = head::Signed::<2>::default();
    assert!(
        Request::try_route(b"GET /?a%31 HTTP/1.1\r\n", Known::ALL, Some(&mut signed))
            .expect("valid escape")
            .is_some()
    );
    assert_eq!(signed.0, Some(31));
    assert_eq!(
        Request::try_route(b"GET /?a%3g HTTP/1.1\r\n", Known::ALL, Some(&mut signed)).err(),
        Some(error::Request::Target(target::Error::Path(
            path::Error::Escape {
                at: 3,
                first: Some(b'3'),
                second: Some(b'g'),
            }
        ))),
    );
}

#[test]
fn prefixes_stay_partial() {
    assert!(matches!(Request::parse(b"GET / HTTP/1.1\r"), Ok(None)));
    let raw = head::ESCAPED_REQUEST_LINE;
    for line in [
        raw,
        b"GET /items HTTP/1.1\r\n",
        b"CONNECT host:80 HTTP/1.1\r\n",
    ] {
        for end in 0..line.len() {
            let prefix = &line[..end];
            assert!(matches!(Request::parse(prefix), Ok(None)), "{end}");
        }
    }
    let line = (Request::parse(raw))
        .expect("complete request line must parse")
        .expect("complete request line must parse");
    assert_eq!(line.method(), b"OPTIONS");
    assert_eq!(line.path(), Some(head::ESCAPED_PATH));
    assert!((line.version()) == (Version::Ten));
    assert_eq!(line.end(), raw.len());
}

#[test]
fn keeps_absolute_spans() {
    let raw = b"GET https://origin.example/items/42?q=rust HTTP/1.1\r\n";
    let line = (Request::parse(raw))
        .expect("complete request line must parse")
        .expect("complete request line must parse");
    assert_eq!(line.path(), Some(b"/items/42".as_slice()));
    assert_eq!(line.authority(), Some(b"origin.example".as_slice()));
}

#[test]
fn rejects_bad_shapes() {
    for raw in [
        b" / HTTP/1.1\r\n".as_slice(),
        b"GET / HTTP/1.1\rx",
        b"GET / HTTP/2.0\r\n",
        b"GET  HTTP/1.1\r\n",
        b"GET /\r\n",
        b"GET / HTTP/1.1 extra\r\n",
        b"GET / HTTP/1.2\r\n",
        b"GET / HTTP/1.1\n\r\n",
        b"G\rET / HTTP/1.1\r\n",
        b"GET /\rhidden HTTP/1.1\r\n",
        b"GET /bad/%zz HTTP/1.1\r\n",
        b"GET * HTTP/1.1\r\n",
        head::CONNECT_ORIGIN,
        head::INVALID_ESCAPE_PREFIX,
    ] {
        assert!(Request::parse(raw).is_err(), "{raw:?}");
    }
}

#[test]
fn admits_rfc3986_bytes() {
    let mut target = [b'g'; 128];
    target[0] = b'/';
    for context in *b"g?" {
        target[1] = context;
        for (len, pos) in [(3, 2), (128, 65)] {
            let mut raw = target[..len].request();
            for byte in u8::MIN..=u8::MAX {
                raw[b"GET ".len() + pos] = byte;
                assert_eq!(
                    matches!(Request::parse(raw.as_slice()), Ok(Some(_))),
                    byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(&byte),
                    "byte {byte:#04x}, context {context:#04x}, length {len}",
                );
            }
        }
    }
}

#[test]
fn scans_all_simd_lanes() {
    const SUFFIX: &[u8] = b"%2f?q=%41??tail";
    for len in 1..=81 {
        let mut target = [b'a'; 81 + SUFFIX.len()];
        target[0] = b'/';
        if len <= 32 {
            check_lane(&target[..len], len - 1, b'\r');
        }
        let path = &mut target[..len + SUFFIX.len()];
        path[len..].copy_from_slice(SUFFIX);
        check_lane(path, len + 2, b'g');
    }
}

fn check_lane(target: &[u8], at: usize, byte: u8) {
    let mut raw = target.request();
    let line = Request::parse(raw.as_slice())
        .expect("line")
        .expect("complete");
    assert_eq!(line.target(), target);
    raw[b"GET ".len() + at] = byte;
    assert!(Request::parse(raw.as_slice()).is_err());
}

#[test]
fn keeps_first_path_error() {
    for at in [15, 16, 17, 31, 32, 33, 63, 64, 65, 79, 80, 81] {
        let mut target = [b'a'; 128];
        target[0] = b'/';
        target[at..at + 4].copy_from_slice(b"#%zz");
        assert_eq!(
            Request::parse(target.request().as_slice()).err(),
            Some(error::Request::Target(target::Error::Path(
                path::Error::Byte { at, byte: b'#' }
            ))),
        );

        target[at..at + 4].copy_from_slice(b"%zz#");
        assert_eq!(
            Request::parse(target.request().as_slice()).err(),
            Some(error::Request::Target(target::Error::Path(
                path::Error::Escape {
                    at,
                    first: Some(b'z'),
                    second: Some(b'z'),
                }
            ))),
        );
    }
}

#[test]
fn filters_method_keys() {
    let get = Known::Get.bit();
    for (raw, mask, matched) in [
        (b"GET / HTTP/1.1\r\n".as_slice(), get, Some(Known::Get)),
        (b"POST / HTTP/1.1\r\n", get, None),
        (b"SYNC / HTTP/1.1\r\n", 0, None),
    ] {
        let line = Request::parse_with(raw, mask)
            .expect("line")
            .expect("complete");
        assert_eq!(line.matched(), matched);
        assert_eq!(line.method(), &raw[..raw.len() - b" / HTTP/1.1\r\n".len()]);
    }

    for (raw, known, form) in [
        (
            b"CONNECT example.test:443 HTTP/1.1\r\n".as_slice(),
            Known::Connect,
            target::Form::Authority,
        ),
        (
            b"OPTIONS * HTTP/1.1\r\n".as_slice(),
            Known::Options,
            target::Form::Asterisk,
        ),
    ] {
        for (methods, matched) in [(0, None), (known.bit(), Some(known))] {
            let line = Request::parse_with(raw, methods)
                .expect("admitted method")
                .expect("complete line");
            assert_eq!(line.method().as_ptr(), raw.as_ptr());
            assert_eq!(line.method(), known.as_str().as_bytes());
            assert_eq!(line.matched(), matched);
            assert!(line.plan().form() == form);
        }
    }
    assert_eq!(
        Request::parse_with(b"G\xffT /%zz HTTP/1.1\r\n", 0).err(),
        Some(error::Request::Syntax),
    );
}

#[test]
fn keeps_method_identity() {
    use field::Error::{Empty, InvalidByte};

    assert_eq!(Method::from(Known::Get), Method::GET);
    for (token, expected) in [
        (method::TRACE, Method::TRACE),
        (method::QUERY, Method::QUERY),
    ] {
        assert_eq!(Method::from_bytes(token), Ok(expected));
    }
    for (token, expected) in [
        (method::INLINE15, (0, 0)),
        (method::OWNED16, (1, method::OWNED16.len())),
    ] {
        let (result, usage) = Tracker::usage(|| Method::from_bytes(token.as_bytes()));
        let method = result.expect("extension");
        assert_eq!(usage, expected);
        assert_eq!(method.as_str(), token);
        assert_eq!(method.as_bytes(), token.as_bytes());
    }
    assert_ne!(
        Method::from_bytes(method::LOWERCASE).expect("lowercase token"),
        Method::GET
    );
    assert_eq!(Method::from_bytes(method::EMPTY), Err(Error::Syntax(Empty)));
    for (token, index, byte) in [(method::SPACE, 3, b' '), (method::NON_ASCII, 7, 255)] {
        assert_eq!(
            Method::from_bytes(token),
            Err(Error::Syntax(InvalidByte { index, byte }))
        );
    }
}

#[test]
fn tokens_keep_offsets() {
    for (end, count) in [(30, 5), (35, 6), (36, 6)] {
        let mut entries = Entries::try_new(QUERY_BYTES, 2..end).expect("query range");
        for [(name, range), (value, span)] in QUERY_FIELDS.iter().take(count) {
            let (key, field) = entries.next().expect("query field").split();
            assert_eq!(key.as_bytes(), *name);
            assert_eq!(key.range(), *range);
            let actual = field.as_bytes();
            assert_eq!((actual, field.start()), (*value, span.start));
            assert_eq!(actual.as_ptr(), QUERY_BYTES[span.start..].as_ptr());
            let actual = field.try_span().expect("span");
            assert_eq!(actual.start()..actual.end(), *span);
        }
        assert!(entries.next().is_none());
    }
}

#[test]
fn fold_resumes() {
    let mut entries = Entries::try_new(QUERY_BYTES, 2..35).expect("query range");
    let (seen, stopped) = entries
        .by_ref()
        .try_fold(0, |seen, entry| {
            let (name, _) = entry.split();
            if name.as_bytes() == QUERY_FIELDS[1][0].0 {
                ops::ControlFlow::Break((seen, name))
            } else {
                ops::ControlFlow::Continue(seen + 1)
            }
        })
        .break_value()
        .expect("stop");
    assert_eq!(seen, 1);
    assert_eq!(stopped.range(), QUERY_FIELDS[1][0].1);
    assert_eq!(
        entries.try_for_each(|entry| Err::<(), _>(entry.split().0.range())),
        Err(QUERY_FIELDS[2][0].1.clone())
    );
    assert_eq!(
        entries.next().expect("resumed").split().0.range(),
        QUERY_FIELDS[3][0].1
    );
    assert_eq!(
        stopped.as_bytes().as_ptr(),
        QUERY_BYTES[QUERY_FIELDS[1][0].1.start..].as_ptr()
    );
    assert_eq!(entries.try_fold(0, |seen, _| Some(seen + 1)), Some(2));
    assert!(entries.next().is_none());
}

#[test]
fn range_errors_are_exact() {
    let capacity = QUERY_BYTES.len();
    assert!(matches!(
        Entries::try_new(QUERY_BYTES, ops::Range { start: 2, end: 1 }),
        Err(RangeError::Order { start: 2, end: 1, capacity: actual }) if actual == capacity
    ));
    assert!(matches!(
        Entries::try_new(QUERY_BYTES, 0..capacity + 1),
        Err(RangeError::Bounds { start: 0, end, capacity: actual })
            if end == capacity + 1 && actual == capacity
    ));
}

#[test]
fn zero_integer_limit() {
    let mut entries = Entries::try_new(b"a=0&b=1", 0..7).expect("query range");
    assert!(matches!(
        entries.field(1).take_integer::<0, false, true>(),
        Ok(0)
    ));
    assert!(matches!(
        entries.field(1).take_integer::<0, false, true>(),
        Err(query::NumberError::Integer(entry, IntError::Overflow)) if entry.range() == (6..7)
    ));
    assert!(entries.next().is_none());
}

#[test]
fn signed_span() {
    let raw = b"/?n=-&n=+1x2&n=7";
    let mut entries = Entries::try_new(raw, 2..raw.len()).expect("query range");
    for (range, cause) in [(4..5, IntError::Empty), (8..12, IntError::InvalidByte)] {
        assert!(matches!(
            entries.field(1).take_integer::<{ i64::MAX as u64 }, true, true>(),
            Err(query::NumberError::Integer(entry, error))
                if error == cause && entry.range() == range
        ));
    }
    assert_eq!(entries.field(1).read().as_bytes(), b"7");
}
