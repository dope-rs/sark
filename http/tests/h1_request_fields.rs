pub mod common;

use common::framing::*;
use core::num::NonZero;
use dope_test::alloc::Tracker;
use sark_http::{
    field::{
        head::{self, Flags, headers::Known},
        text::IntError,
    },
    h1::{
        codec::decode::response::Decoder,
        framing::{Admission, RequestBody},
        head::{
            line::Version,
            request::{Coding, Fields},
        },
    },
    payload::response::Method,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty() {
    let fields = Fields::from_headers(&[HOST]).expect("host");
    assert_eq!(fields.message.length(), None);
    assert!(!fields.message.has_coding());
    assert!(!fields.message.is_chunked());
    assert_eq!(
        fields.admit(b"GET", b"/").map(Admission::body),
        Ok(RequestBody::Empty)
    );
}

#[test]
fn content_lengths() {
    for (value, length) in [
        (b"42".as_slice(), 42),
        (b"  42  ", 42),
        (b"0", 0),
        (b"0042", 42),
    ] {
        let fields = Fields::from_headers(&[HOST, (b"Content-Length", value)]).expect("length");
        assert_eq!(fields.message.length(), Some(length));
        let body = NonZero::new(length).map_or(RequestBody::Empty, RequestBody::Fixed);
        assert_eq!(fields.admit(b"GET", b"/").map(Admission::body), Ok(body));
    }
}

#[test]
fn rejects_invalid_lengths() {
    use sark_http::h1::field::Error::DuplicateContentLength;

    let repeated = head::Error::Message(DuplicateContentLength);
    for value in [b"42", b"99"] {
        assert_eq!(
            Fields::from_headers(&[(b"Content-Length", b"42"), (b"Content-Length", value)]).err(),
            Some(repeated)
        );
    }
    for value in [
        &[0xff, 0xfe][..],
        b"abc",
        b"-5",
        b"99999999999999999999999999999",
        b"",
        b"   ",
    ] {
        assert!(
            matches!(
                Fields::from_headers(&[(b"Content-Length", value)]),
                Err(head::Error::ContentLength(_))
            ),
            "accepted {value:?}"
        );
    }
}

#[test]
fn expectation_without_body() {
    use sark_http::h1::{field::expect, framing::RequestError, head::Semantic};
    for (value, expected) in [
        (b"100-continue".as_slice(), Ok(expect::Decision::None)),
        (
            b"some-other",
            Err(Semantic::Admission(RequestError::Expectation(
                expect::Error::Unsupported,
            ))),
        ),
    ] {
        let fields = Fields::from_headers(&[HOST, (b"Expect", value)]).expect("expect field");
        assert_eq!(
            fields.admit(b"GET", b"/").map(Admission::expectation),
            expected
        );
    }
}

#[test]
fn recognizes_header_names() {
    for ignored in [b"".as_slice(), b"X-Custom"] {
        let fields = Fields::from_headers(&[(ignored, b"ignored"), (b"CONTENT-LENGTH", b"42")])
            .expect("length after unknown name");
        assert_eq!(fields.message.length(), Some(42));
    }
    let fields = Fields::from_headers(&[
        HOST,
        (b"TRANSFER-ENCODING", b"CHUNKED"),
        (b"EXPECT", b"100-Continue"),
    ])
    .expect("mixed-case fields");
    let admit = fields.admit(b"GET", b"/").expect("chunked request");
    assert_eq!(admit.body(), RequestBody::Chunked);
    assert!(admit.expectation().is_continue());
}

#[test]
fn transfer_codings() {
    use sark_http::h1::{field::value, framing, head::Semantic};

    let name = b"Transfer-Encoding".as_slice();
    let chunked = (name, b"chunked".as_slice());
    let gzip = (name, b"gzip".as_slice());
    let combined = (name, b"gzip, chunked".as_slice());
    for headers in [
        &[HOST, chunked][..],
        &[HOST, combined],
        &[HOST, gzip, chunked],
    ] {
        let fields = Fields::from_headers(headers).expect("chunked coding");
        assert!(fields.message.has_coding());
        assert!(fields.message.is_chunked());
        assert_eq!(
            fields.admit(b"GET", b"/").map(Admission::body),
            Ok(RequestBody::Chunked)
        );
    }
    for invalid in [b"chunked, gzip".as_slice(), b"chunked, chunked"] {
        assert_eq!(
            Fields::from_headers(&[(name, invalid)]).err(),
            Some(head::Error::TransferEncoding(value::Error::InvalidOrdering))
        );
    }
    let fields = Fields::from_headers(&[HOST, gzip]).expect("gzip field");
    assert!(fields.message.has_coding());
    assert!(!fields.message.is_chunked());
    let cause = framing::RequestError::Framing(framing::Error::UnframedRequestTransferEncoding);
    assert_eq!(
        fields.admit(b"GET", b"/").err(),
        Some(Semantic::Admission(cause))
    );
}

#[test]
fn length_completes_once() {
    for &(raw, start, end, tail) in LENGTH_LINES {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        for split in 0..raw.len() {
            assert!(matches!(
                Known::ContentLength.scan_line(
                    &mut scan,
                    &mut flags,
                    &raw[..split],
                    Version::Eleven
                ),
                Ok(None)
            ));
        }
        assert_eq!(scan.message.length(), None);
        let bounds = Known::ContentLength
            .scan_line(&mut scan, &mut flags, raw, Version::Eleven)
            .expect("valid length")
            .expect("complete length");
        assert_eq!(
            (bounds.start(), bounds.end(), bounds.tail()),
            (start, end, tail)
        );
        assert!(
            Known::ContentLength.scan_line(&mut scan, &mut flags, raw, Version::Eleven)
                == Err(head::Error::Message(
                    sark_http::h1::field::Error::DuplicateContentLength
                ))
        );
        assert_eq!(scan.message.length(), Some(123));
        assert!(flags == Flags::default());
    }
}

#[test]
fn length_error_keeps_state() {
    let mut scan = Fields::default();
    scan.message = scan.message.try_length(7).expect("prior length");
    let mut flags = Flags::default();
    for &(raw, error) in INVALID_LENGTH_LINES {
        assert!(
            Known::ContentLength.scan_line(&mut scan, &mut flags, raw, Version::Eleven)
                == Err(head::Error::ContentLength(error))
        );
        assert_eq!(scan.message.length(), Some(7));
        assert!(flags == Flags::default());
    }
}

#[test]
fn failure_is_transactional() {
    let mut scan = Fields::default();
    let mut flags = Flags::default();
    assert!(
        Known::ContentLength.apply(&mut scan, &mut flags, b"x", Version::Eleven)
            == Err(head::Error::ContentLength(IntError::InvalidByte))
    );
    assert_eq!(scan.message.length(), None);
    assert!((flags) == (Flags::default()));

    assert!(
        Known::Connection
            .apply(&mut scan, &mut flags, b"close,\0", Version::Eleven)
            .is_err()
    );
    assert!(!scan.routing.connection().is_close());
    assert!((flags) == (Flags::default()));

    Known::AcceptEncoding
        .apply(&mut scan, &mut flags, ACCEPT_GZIP, Version::Eleven)
        .expect("gzip");
    let prior = flags;
    assert!(
        Known::AcceptEncoding.scan_line(&mut scan, &mut flags, INVALID_GZIP_LINE, Version::Eleven)
            == Err(head::Error::Value)
    );
    assert!(scan.message.coding() == Coding::Gzip);
    assert!(flags == prior);
}

#[test]
fn rejects_cl_te_second() {
    for headers in [
        [
            (Known::ContentLength, b"5".as_slice()),
            (Known::TransferEncoding, b"chunked".as_slice()),
        ],
        [
            (Known::TransferEncoding, b"chunked".as_slice()),
            (Known::ContentLength, b"5".as_slice()),
        ],
    ] {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        (headers[0]
            .0
            .apply(&mut scan, &mut flags, headers[0].1, Version::Eleven))
        .expect("test operation must succeed");
        assert!(
            headers[1]
                .0
                .apply(&mut scan, &mut flags, headers[1].1, Version::Eleven)
                .is_err()
        );
    }
}

#[test]
fn accumulates_connection() {
    for (lines, keep, close) in [
        (
            &[b" Upgrade\r\n".as_slice(), b" keep-alive, close\r\n"][..],
            true,
            true,
        ),
        (
            &[b" Upgrade\r\n".as_slice(), b"keep-alive\r\n"][..],
            true,
            false,
        ),
        (
            &[b" Upgrade\r\n".as_slice(), b" ClOsE\r\n"][..],
            false,
            true,
        ),
    ] {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        for line in lines {
            assert!(
                (Known::Connection.scan_line(&mut scan, &mut flags, line, Version::Eleven))
                    .expect("test operation must succeed")
                    .is_some()
            );
        }

        let state = scan.routing.connection();
        assert!(state.is_upgrade());
        assert_eq!(state.is_keep(), keep);
        assert_eq!(state.is_close(), close);
    }
}

#[test]
fn admits_generated_upgrade() {
    use sark_http::h1::{head::Semantic, switch};

    let conn = (b"Connection".as_slice(), b"Upgrade".as_slice());
    let upgrade = (b"Upgrade".as_slice(), b"websocket".as_slice());
    let partial = Semantic::Transition(switch::Error::IncompleteUpgradeRequest);
    for field in [conn, upgrade] {
        let fields = Fields::from_headers(&[HOST, field]).expect("field");
        assert_eq!(
            fields.transition(Method::Other, Version::Eleven),
            Err(partial)
        );
    }
    let fields = Fields::from_headers(&[HOST, conn, upgrade]).expect("upgrade fields");
    assert_eq!(
        fields.admit(b"GET", b"/").map(Admission::body),
        Ok(RequestBody::Empty)
    );
    assert_eq!(
        fields.transition(Method::Other, Version::Eleven),
        Ok(switch::Intent::Upgrade)
    );
}

#[test]
fn rejects_bad_authority() {
    use sark_http::{
        h1::{
            framing::RequestError,
            head::Semantic,
            target::{Error::MissingHost, HostError},
        },
        uri,
    };

    let missing = Semantic::Admission(RequestError::Authority(MissingHost));
    assert_eq!(Fields::default().admit(b"GET", b"/").err(), Some(missing));
    for (headers, cause) in [
        (
            &[HOST, (b"Host", b"second.example")][..],
            HostError::Duplicate,
        ),
        (
            &[(b"Host".as_slice(), b"user@origin".as_slice())],
            HostError::Authority(uri::Error::InvalidHost),
        ),
        (
            &[(b"Host".as_slice(), b"origin:http".as_slice())],
            HostError::Authority(uri::Error::InvalidPort),
        ),
    ] {
        assert_eq!(
            Fields::from_headers(headers).err(),
            Some(head::Error::Host(cause))
        );
    }
}

#[test]
fn uses_target_authority() {
    use sark_http::h1::{head::Semantic, target};

    for (method, target, host) in [
        (
            b"GET".as_slice(),
            b"https://origin.example/items".as_slice(),
            b"".as_slice(),
        ),
        (b"OPTIONS", b"*", b"origin.example"),
    ] {
        let fields = Fields::from_headers(&[(b"Host", host)]).expect("host");
        assert_eq!(
            fields.admit(method, target).map(Admission::body),
            Ok(RequestBody::Empty)
        );
    }
    let fields = Fields::from_headers(&[HOST]).expect("host");
    assert_eq!(
        fields.admit(b"GET", b"*").err(),
        Some(Semantic::Authority(target::Error::InvalidTarget))
    );
}

#[test]
fn rejects_h1_trailers() {
    let raw: &[u8] = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
0\r\nContent-Length: 999\r\nHost: evil\r\nConnection: close\r\nX-Good: yes\r\n\r\n";
    assert!(Decoder::new(Method::Other).decode(raw).is_err());
}

#[test]
fn authority_has_no_alloc() {
    use sark_http::{
        field::head::{Flags, headers::Known},
        h1::{framing::RequestBody, head::request::Fields, target},
    };

    let (frame, alloc) = Tracker::count(|| {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        let result = Known::Host.apply(&mut scan, &mut flags, AUTHORITY, Version::Eleven);
        let () = result.expect("one valid Host field must apply");
        let result = target::Target::parse(b"GET", AUTHORITY_TARGET);
        let target = result.expect("origin-form target must parse");
        let result = scan.admit_target(target, Version::Eleven, target::Policy::Require);
        let target = result.expect("Host must satisfy required authority");
        target.body()
    });

    assert!((frame) == (RequestBody::Empty));
    assert_eq!(alloc, 0);
}
