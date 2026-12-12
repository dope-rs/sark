pub mod common;

use std::{iter, ops};

use common::head::{self, Request as _, method};
use common::{QUERY_BYTES, QUERY_FIELDS};
use dope_test::alloc::Tracker;
use sark_http::{
    field::{self, text::IntError},
    h1::{
        head::line::{Request, Version, error},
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
    let raw = b"GET /items?ignored=yes HTTP/1.1\r\nHost: example\r\n\r\n";
    let line = (Request::parse(raw))
        .expect("complete request line must parse")
        .expect("complete request line must parse");

    assert_eq!(line.method(), b"GET");
    assert_eq!(line.target(), b"/items?ignored=yes");
    assert_eq!(line.path(), Some(b"/items".as_slice()));
    assert_eq!(
        line.query().map(|query| query.as_bytes()),
        Some(b"ignored=yes".as_slice())
    );
    assert!((line.version()) == (Version::Eleven));
    assert_eq!(&raw[line.end()..], b"Host: example\r\n\r\n");
}

#[test]
fn classifies_failures() {
    assert!(matches!(Request::parse(b"GET / HTTP/1.1\r"), Ok(None)));
    assert!(Request::parse(b"GET / HTTP/1.1\rx").is_err());
    assert!(Request::parse(b"GET / HTTP/2.0\r\n").is_err());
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
        let mut signed = head::Signed::<1>::default();
        Request::try_route(wire.as_slice(), Known::ALL, Some(&mut signed))
            .expect("valid line")
            .expect("complete line");
        assert_eq!(signed.0, Some(i64::MIN), "{cut}");
    }
}

#[test]
fn exact_suffixes() {
    let plain = b"GET /pipeline HTTP/1.1\r\nHost: a\r\n\r\n";
    let mut signed = head::Signed::<1>::default();
    assert!(Request::queried(plain.as_slice(), Known::Get, 9, Some(&mut signed)).is_none());
    let line = Request::matched(plain.as_slice(), Known::Get, 9).expect("space after the route");
    assert_eq!(line.target(), b"/pipeline");
    assert_eq!(line.path(), Some(b"/pipeline".as_slice()));
    assert!(line.query().is_none());
    assert!(line.version() == Version::Eleven);
    assert_eq!(line.matched(), Some(Known::Get));
    assert_eq!(&plain[line.end()..], b"Host: a\r\n\r\n");
    assert_eq!(signed.0, None);

    let query = b"GET /pipeline?n=-42 HTTP/1.0\r\n\r\n";
    let mut signed = head::Signed::<1>::default();
    assert!(Request::matched(query.as_slice(), Known::Get, 9).is_none());
    let line = Request::queried(query.as_slice(), Known::Get, 9, Some(&mut signed))
        .expect("query after the route");
    let whole = Request::parse(query.as_slice())
        .expect("valid line")
        .expect("complete line");
    assert_eq!(signed.0, Some(-42));
    assert_eq!(line.target(), whole.target());
    assert_eq!(line.path(), whole.path());
    assert_eq!(
        line.query().map(|query| query.as_bytes()),
        Some(b"n=-42".as_slice())
    );
    assert!(line.version() == whole.version());
    assert_eq!(line.end(), whole.end());

    let mut signed = head::Signed::<1>::default();
    for wire in [
        b"GET /pipelineX HTTP/1.1\r\n".as_slice(),
        b"GET /pipeline HTTP/1.1\r",
        b"GET /pipeline HTTP/2.0\r\n",
        b"GET /pipeline?n=1",
        b"GET /pipeline?n=\x01 HTTP/1.1\r\n",
        b"GET /pipe",
    ] {
        assert!(Request::matched(wire, Known::Get, 9).is_none());
        assert!(Request::queried(wire, Known::Get, 9, Some(&mut signed)).is_none());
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
        Request::try_route(b"GET /?a%3g HTTP/1.1\r\n", Known::ALL, Some(&mut signed))
            .err(),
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
fn checks_separator_lanes() {
    for len in 1..=32 {
        let mut raw = b"GET ".to_vec();
        let start = raw.len();
        raw.push(b'/');
        raw.extend(iter::repeat_n(b'a', len - 1));
        raw.extend_from_slice(b" HTTP/1.1\r\n");

        let line = (Request::parse(raw.as_slice()))
            .expect("complete request line must parse")
            .expect("complete request line must parse");
        assert_eq!(line.target(), &raw[start..start + len]);

        raw[start + len - 1] = b'\r';
        assert!(Request::parse(raw.as_slice()).is_err());
    }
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
    for byte in u8::MIN..=u8::MAX {
        let ordinary = byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/".contains(&byte);
        for context in *b"g?" {
            let short = [b'/', context, byte];
            let mut wide = [b'g'; 128];
            wide[0] = b'/';
            wide[1] = context;
            wide[65] = byte;
            for target in [short.as_slice(), wide.as_slice()] {
                assert_eq!(
                    matches!(Request::parse(target.request().as_slice()), Ok(Some(_))),
                    ordinary || byte == b'?',
                    "byte {byte:#04x}, context {context:#04x}, length {}",
                    target.len(),
                );
            }
        }
    }
}

#[test]
fn scans_all_simd_lanes() {
    for pad in 0..=80 {
        let mut target = vec![b'/'];
        target.extend(iter::repeat_n(b'a', pad));
        target.extend_from_slice(b"%2f?q=%41??tail");
        let raw = target.request();
        let line = (Request::parse(raw.as_slice()))
            .expect("complete request line must parse")
            .expect("complete request line must parse");
        assert_eq!(line.target(), target);

        let percent = 1 + pad;
        target[percent + 2] = b'g';
        assert!(Request::parse(target.request().as_slice()).is_err());
    }
}

#[test]
fn stops_before_headers() {
    let raw =
        b"GET /%2f?q=?? HTTP/1.1\r\nX-Ignored: %zz#????????????????????????????????\xff\r\n\r\n";
    let line = Request::parse(raw)
        .expect("valid request line")
        .expect("complete request line");
    assert_eq!(line.path(), Some(b"/%2f".as_slice()));
    assert_eq!(
        line.query().map(|query| query.as_bytes()),
        Some(b"q=??".as_slice())
    );
    assert_eq!(line.end(), 24);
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
    let get = (Request::parse_with(b"GET / HTTP/1.1\r\n", Known::Get.bit()))
        .expect("complete request line must parse")
        .expect("complete request line must parse");
    assert!((get.matched()) == (Some(Known::Get)));

    let post = (Request::parse_with(b"POST / HTTP/1.1\r\n", Known::Get.bit()))
        .expect("complete request line must parse")
        .expect("complete request line must parse");
    assert!(post.matched().is_none());

    let ext = (Request::parse_with(b"SYNC / HTTP/1.1\r\n", 0))
        .expect("complete request line must parse")
        .expect("complete request line must parse");
    assert_eq!(ext.method(), b"SYNC");
    assert!(ext.matched().is_none());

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
    assert_eq!(Method::from(Known::Get), Method::GET);
    assert_eq!(
        Method::from_bytes(method::TRACE).expect("trace"),
        Method::TRACE
    );
    assert_eq!(
        Method::from_bytes(method::QUERY).expect("query"),
        Method::QUERY
    );

    let (short, usage) = Tracker::usage(|| Method::from_bytes(method::INLINE15.as_bytes()));
    let short = short.expect("inline extension");
    assert_eq!(usage, (0, 0));
    let (long, usage) = Tracker::usage(|| Method::from_bytes(method::OWNED16.as_bytes()));
    let long = long.expect("owned extension");
    assert_eq!(usage, (1, method::OWNED16.len()));
    assert_eq!(short.as_str(), method::INLINE15);
    assert_eq!(long.as_bytes(), method::OWNED16.as_bytes());
    assert_ne!(
        Method::from_bytes(method::LOWERCASE).expect("lowercase token"),
        Method::GET
    );
}

#[test]
fn retains_token_failure() {
    assert_eq!(
        Method::from_bytes(method::EMPTY),
        Err(Error::Syntax(field::Error::Empty))
    );
    assert_eq!(
        Method::from_bytes(method::SPACE),
        Err(Error::Syntax(field::Error::InvalidByte {
            index: 3,
            byte: b' '
        })),
    );
    assert_eq!(
        Method::from_bytes(method::NON_ASCII),
        Err(Error::Syntax(field::Error::InvalidByte {
            index: 7,
            byte: 255
        })),
    );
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
