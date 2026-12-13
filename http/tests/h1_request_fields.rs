use core::convert::Infallible;
pub mod common;

use common::framing::*;
use common::head::{Count, Reject};
use core::num::NonZero;
use dope_test::alloc::Tracker;
use sark_http::{
    field::{
        head::{self, Flags, headers::Known},
        text::IntError,
    },
    h1::{
        codec::decode::response::Decoder,
        field::{
            Cursor, End,
            Error::{ContentLengthWithTransferEncoding, DuplicateContentLength},
            Progress,
        },
        framing::{Admission, RequestBody},
        head::{
            Error, MAX_BYTES, Semantic,
            line::{Request, Version},
            request::{Coding, Fields},
        },
        target::{self, HostError},
    },
    payload::response::Method,
    request::Layout,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn content_lengths() {
    let fields = Fields::from_headers(&[HOST]).expect("host");
    assert!(fields.message.try_length(0).is_ok());
    assert_eq!(
        fields.admit(b"GET", b"/").map(Admission::body),
        Ok(RequestBody::Empty)
    );

    let name = b"Content-Length".as_slice();
    for (value, length) in [
        (b"42".as_slice(), 42),
        (b"  42  ", 42),
        (b"0", 0),
        (b"0042", 42),
    ] {
        let fields = Fields::from_headers(&[HOST, (name, value)]).expect("length");
        assert_eq!(
            fields.message.try_length(1).err(),
            Some(DuplicateContentLength)
        );
        let body = NonZero::new(length).map_or(RequestBody::Empty, RequestBody::Fixed);
        assert_eq!(fields.admit(b"GET", b"/").map(Admission::body), Ok(body));
    }
    let repeated = head::Error::Message(DuplicateContentLength);
    for value in [b"42", b"99"] {
        assert_eq!(
            Fields::from_headers(&[(name, b"42"), (name, value)]).err(),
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
        let result = Fields::from_headers(&[(name, value)]);
        assert!(
            matches!(result, Err(head::Error::ContentLength(_))),
            "accepted {value:?}"
        );
    }
}

#[test]
fn expectation() {
    use sark_http::h1::{field::expect, framing::RequestError};
    let cause = Semantic::Admission(RequestError::Expectation(expect::Error::Unsupported));
    for (value, expected) in [
        (b"100-continue".as_slice(), Ok(expect::Decision::None)),
        (b"some-other", Err(cause)),
    ] {
        let fields = Fields::from_headers(&[HOST, (b"Expect", value)]).expect("expect field");
        assert_eq!(
            fields.admit(b"GET", b"/").map(Admission::expectation),
            expected
        );
    }
    let post = Fields::from_headers(POST_FIELDS).expect("fixed body");
    let mut fields = post;
    fields.message = fields.message.with_expect(b"100-Continue");
    assert_eq!(
        fields.admit(b"POST", b"/").map(Admission::expectation),
        Ok(expect::Decision::Continue)
    );
    let mut fields = post;
    for value in [b"100-continue, fancy".as_slice(), b"100-continue"] {
        fields.message = fields.message.with_expect(value);
        assert_eq!(
            fields.admit(b"POST", b"/").map(Admission::expectation),
            Err(cause)
        );
    }
}

#[test]
fn recognizes_header_names() {
    for ignored in [b"".as_slice(), b"X-Custom"] {
        let fields =
            Fields::from_headers(&[HOST, (ignored, b"ignored"), (b"CONTENT-LENGTH", b"42")])
                .expect("length after unknown name");
        assert_eq!(
            fields.admit(b"GET", b"/").map(Admission::body),
            Ok(RequestBody::Fixed(NonZero::new(42).expect("positive")))
        );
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
    use sark_http::h1::{field::value, framing};

    let name = b"Transfer-Encoding".as_slice();
    let chunked = (name, b"chunked".as_slice());
    let gzip = (name, b"gzip".as_slice());
    let combined = (name, b"gzip, chunked".as_slice());
    let cause = framing::RequestError::Framing(framing::Error::UnframedRequestTransferEncoding);
    let body = Ok(RequestBody::Chunked);
    for (headers, expected) in [
        (&[HOST, chunked][..], body),
        (&[HOST, combined], body),
        (&[HOST, gzip, chunked], body),
        (&[HOST, gzip], Err(Semantic::Admission(cause))),
    ] {
        let fields = Fields::from_headers(headers).expect("coding");
        assert_eq!(fields.admit(b"GET", b"/").map(Admission::body), expected);
    }
    for invalid in [b"chunked, gzip".as_slice(), b"chunked, chunked"] {
        assert_eq!(
            Fields::from_headers(&[(name, invalid)]).err(),
            Some(head::Error::TransferEncoding(value::Error::InvalidOrdering))
        );
    }
    let length = (Known::ContentLength, b"5".as_slice());
    let coding = (Known::TransferEncoding, chunked.1);
    for ((first, value), (second, next)) in [(length, coding), (coding, length)] {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        first
            .apply(&mut scan, &mut flags, value, Version::Eleven)
            .expect("first");
        assert_eq!(
            second.apply(&mut scan, &mut flags, next, Version::Eleven),
            Err(head::Error::Message(ContentLengthWithTransferEncoding))
        );
    }
}

#[test]
fn length_completes_once() {
    let host = Fields::from_headers(&[HOST]).expect("host");
    let length = Known::ContentLength;
    for &(raw, start, end, tail) in LENGTH_LINES {
        let mut scan = host;
        let mut flags = Flags::default();
        for split in 0..raw.len() {
            assert!(matches!(
                length.scan_line(&mut scan, &mut flags, &raw[..split], Version::Eleven),
                Ok(None)
            ));
        }
        assert!(scan.message.try_length(0).is_ok());
        let bounds = length
            .scan_line(&mut scan, &mut flags, raw, Version::Eleven)
            .expect("valid length")
            .expect("complete length");
        assert_eq!(
            (bounds.start(), bounds.end(), bounds.tail()),
            (start, end, tail)
        );
        assert!(
            length.scan_line(&mut scan, &mut flags, raw, Version::Eleven)
                == Err(head::Error::Message(DuplicateContentLength))
        );
        assert_eq!(
            scan.admit(b"GET", b"/").map(Admission::body),
            Ok(RequestBody::Fixed(NonZero::new(123).expect("positive")))
        );
        assert!(flags == Flags::default());
    }
}

#[test]
fn length_error_keeps_state() {
    let mut scan = Fields::from_headers(&[HOST, (b"Content-Length", b"7")]).expect("prior length");
    let mut flags = Flags::default();
    for &(raw, error) in INVALID_LENGTH_LINES {
        assert!(
            Known::ContentLength.scan_line(&mut scan, &mut flags, raw, Version::Eleven)
                == Err(head::Error::ContentLength(error))
        );
        assert_eq!(
            scan.admit(b"GET", b"/").map(Admission::body),
            Ok(RequestBody::Fixed(NonZero::new(7).expect("positive")))
        );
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
    assert!(scan.message.try_length(0).is_ok());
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
fn accumulates_connection() {
    for (next, keep, close) in [
        (b" keep-alive, close\r\n".as_slice(), true, true),
        (b"keep-alive\r\n", true, false),
        (b" ClOsE\r\n", false, true),
    ] {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        for line in [b" Upgrade\r\n".as_slice(), next] {
            Known::Connection
                .scan_line(&mut scan, &mut flags, line, Version::Eleven)
                .expect("valid connection")
                .expect("complete line");
        }

        let state = scan.routing.connection();
        assert!(state.is_upgrade());
        assert_eq!(state.is_keep(), keep);
        assert_eq!(state.is_close(), close);
    }
}

#[test]
fn admits_generated_upgrade() {
    use sark_http::h1::switch;

    let conn = (b"Connection".as_slice(), b"Upgrade".as_slice());
    let upgrade = (b"Upgrade".as_slice(), b"websocket".as_slice());
    let partial = Err(Semantic::Transition(
        switch::Error::IncompleteUpgradeRequest,
    ));
    for (headers, expected) in [
        (&[HOST, conn][..], partial),
        (&[HOST, upgrade], partial),
        (&[HOST, conn, upgrade], Ok(switch::Intent::Upgrade)),
    ] {
        let fields = Fields::from_headers(headers).expect("upgrade fields");
        assert_eq!(fields.transition(Method::Other, Version::Eleven), expected);
        if expected.is_ok() {
            assert_eq!(
                fields.admit(b"GET", b"/").map(Admission::body),
                Ok(RequestBody::Empty)
            );
        }
    }
}

#[test]
fn rejects_h1_trailers() {
    let raw: &[u8] = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
0\r\nContent-Length: 999\r\nHost: evil\r\nConnection: close\r\nX-Good: yes\r\n\r\n";
    assert!(Decoder::new(Method::Other).decode(raw).is_err());
}

#[test]
fn unlocated_host_layout() {
    use sark_http::h1::switch;

    let line = Request::parse(b"GET / HTTP/1.1\r\n".as_slice())
        .expect("request")
        .expect("complete");
    let mut fields = Fields::default();
    let mut flags = Flags::default();
    let bounds = Known::Host
        .scan_line(
            &mut fields,
            &mut flags,
            b" origin.example\r\n",
            line.version(),
        )
        .expect("host");
    assert!(bounds.is_some());
    assert!(matches!(
        fields.try_admit::<Infallible, Infallible, Layout>(&line, Method::Other),
        Err(Error::Layout(target::Error::InvalidHost))
    ));
    assert!(matches!(
        fields.try_admit::<Infallible, Infallible, ()>(&line, Method::Other),
        Err(Error::Layout(target::Error::InvalidHost))
    ));
    Known::Connection
        .apply(&mut fields, &mut flags, b"upgrade", line.version())
        .expect("connection");
    assert!(matches!(
        fields.try_admit::<Infallible, Infallible, ()>(&line, Method::Other),
        Err(Error::Method(Semantic::Transition(
            switch::Error::IncompleteUpgradeRequest
        )))
    ));
}

#[test]
fn projected_heads() {
    for bytes in [
        b"GET /one HTTP/1.1\r\nHost: a\r\n\r\n".as_slice(),
        b"LOOKUP /two?q HTTP/1.1\r\nHost: a\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx",
    ] {
        let line = Request::parse(bytes).expect("request").expect("line");
        let line = line.request();
        let (end, wire) =
            Cursor::request::<(), (), Layout, false>(&line, 4, Method::Other, &mut (), &mut ())
                .expect("wire scan")
                .expect("complete");
        let (stop, values) =
            Cursor::request::<(), (), (), false>(&line, 4, Method::Other, &mut (), &mut ())
                .expect("values scan")
                .expect("complete");
        assert_eq!(wire.layout.target().get(bytes), Some(line.target()));
        assert_eq!(end.wire_len(), stop.wire_len());
        assert!(wire.framing == values.framing);
        assert!(wire.connection == values.connection);
        assert_eq!(wire.coding, values.coding);
    }
}

#[test]
fn host_byte_classes() {
    let start = b"GET / HTTP/1.1\r\nHost: ".len();
    for at in [0, 7, 15, 16, 21] {
        let mut wire = *b"GET / HTTP/1.1\r\nHost: abcdefghijklmnopqrstuv:8080\r\n\r\n";
        for byte in 0..=u8::MAX {
            wire[start + at] = byte;
            let line = Request::parse(wire.as_slice())
                .expect("valid line")
                .expect("complete line");
            let scanned = Cursor::request::<(), (), Layout, false>(
                &line.request(),
                128,
                Method::Other,
                &mut (),
                &mut (),
            );
            let plain = byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-');
            let outside = byte <= b' ' || byte >= 0x7f || b"/?#@:[]\\\"<>^`{|}".contains(&byte);
            match scanned {
                Ok(Some((_, head))) => {
                    let blank = at == 0 && matches!(byte, b' ' | b'\t');
                    assert!(!outside || blank, "{at} {byte}");
                    assert_eq!(
                        head.layout.authority().and_then(|s| s.get(&wire)),
                        Some(&wire[start + usize::from(blank)..wire.len() - 4])
                    );
                }
                _ => assert!(!plain, "{at} {byte}"),
            }
        }
    }
}

#[test]
fn host_wire_span() {
    for space in [b"".as_slice(), b" ", b"\t", b" \t", b"\t \t", b"    \t"] {
        let wire = [b"GET / HTTP/1.1\r\nHoSt:", space, b"example:80\t \r\n\r\n"].concat();
        let line = Request::parse(wire.as_slice())
            .expect("valid line")
            .expect("complete line");
        let (end, head) = Cursor::request::<(), (), Layout, true>(
            &line.request(),
            128,
            Method::Other,
            &mut (),
            &mut (),
        )
        .expect("admitted")
        .expect("complete fields");
        assert_eq!(end.wire_len().get() as usize, wire.len());
        assert_eq!(
            head.layout.authority().and_then(|s| s.get(&wire)),
            Some(b"example:80".as_slice())
        );
    }
}

#[test]
fn host_after_other_fields() {
    use sark_http::uri;

    let first = b"X-A: x\r\nHost: [::1]:443\r\nX-B: y\r\n";
    for (last, expected) in [
        (b"host: second\r\n\r\n".as_slice(), HostError::Duplicate),
        (
            b"host: second:x\r\n\r\n",
            HostError::Authority(uri::Error::InvalidPort),
        ),
    ] {
        let input = [first.as_slice(), last].concat();
        let error = Cursor::fields(4)
            .scan::<(), (), false>(
                &mut (),
                &mut (),
                &mut Fields::default(),
                &mut Flags::default(),
                &input,
                Version::Eleven,
            )
            .err();
        assert!(matches!(error,
            Some(Error::Field { start, available, cause: head::Error::Host(cause) })
            if start == first.len() && available == last.len() && cause == expected
        ));
    }
}

#[test]
fn host_line_boundaries() {
    for len in [8, 14, 15, 16, 17, 31, 32] {
        for colon in [0, len / 2, len - 1, len] {
            let mut wire = [b'1'; 36];
            wire[colon] = b':';
            wire[len..len + 4].copy_from_slice(b"\r\n\r\n");
            for at in 0..len {
                let original = wire[at];
                for byte in [b'1', b':', b'a', b'%', b'[', b']', b'@', b'+', 0x80] {
                    wire[at] = byte;
                    let expected = Known::Host.apply(
                        &mut Fields::default(),
                        &mut Flags::default(),
                        &wire[..len],
                        Version::Eleven,
                    );
                    let actual = Known::Host.scan_line(
                        &mut Fields::default(),
                        &mut Flags::default(),
                        &wire[..len + 4],
                        Version::Eleven,
                    );
                    assert_eq!(
                        actual.map(|bounds| bounds.map(|b| (b.start(), b.end(), b.tail()))),
                        expected.map(|()| Some((0, len, len))),
                        "length {len}, colon {colon}, byte {at}={byte}",
                    );
                }
                wire[at] = original;
            }
        }
    }
}

fn unselected<const START: usize>(
    count: usize,
    input: &[u8],
) -> Result<Option<End>, Error<IntError, Infallible>> {
    let mut set = false;
    let result = Cursor::fields(count).scan::<Count<START>, (), false>(
        &mut set,
        &mut (),
        &mut Fields::default(),
        &mut Flags::default(),
        input,
        Version::Eleven,
    );
    assert!(!set);
    result
}

#[test]
fn bounds_head_length() {
    let mut input = Count::oversized();
    assert!(
        matches!(unselected::<0>(128, &input), Err(Error::Length { len }) if len == MAX_BYTES + 1)
    );
    input.truncate(MAX_BYTES - 4);
    input.extend_from_slice(b"\r\n\r\n");
    input.resize(2 * MAX_BYTES, 0xa5);
    assert!(
        matches!(unselected::<0>(128, &input), Ok(Some(end)) if end.wire_len().get() as usize == MAX_BYTES)
    );
}

#[test]
fn keeps_prefix_cursor() {
    let host = b"HoSt: local\r\n\r\n";
    assert!(matches!(unselected::<4>(16, host), Ok(Some(_))));
    std::assert_matches!(
        unselected::<5>(16, host).err(),
        Some(Error::Name {
            offset: 5,
            actual: b' '
        })
    );
    std::assert_matches!(
        unselected::<8>(16, b"Content-Length: invalid\r\n\r\n").err(),
        Some(Error::Field {
            cause: head::Error::ContentLength(IntError::InvalidByte),
            ..
        })
    );
}

#[test]
fn schema_before_permit() {
    for (wire, selected) in [(b"X-Count: x\r\n", true), (b"X-Other: x\r\n", false)] {
        for split in [9, wire.len()] {
            let mut cursor = Cursor::fields(1);
            let mut permit = Reject::default();
            let mut set = false;
            let mut fields = Fields::default();
            let mut flags = Flags::default();
            let error = match cursor.scan::<Count, Reject, false>(
                &mut set,
                &mut permit,
                &mut fields,
                &mut flags,
                &wire[..split],
                Version::Eleven,
            ) {
                Err(error) if split == wire.len() => error,
                Ok(None) if split < wire.len() => {
                    assert!(!set && !permit.0);
                    let Progress::Field(line) = cursor.read(&mut &wire[split..]).expect("field")
                    else {
                        panic!("expected complete field");
                    };
                    line.bind(wire)
                        .expect("range")
                        .apply::<Count, Reject, false>(
                            &mut set,
                            &mut permit,
                            &mut fields,
                            &mut flags,
                            Version::Eleven,
                        )
                        .err()
                        .expect("field rejected")
                }
                _ => panic!("unexpected admission"),
            };
            assert_eq!((set, permit.0), (selected, !selected));
            if selected {
                assert!(matches!(error, Error::Header(IntError::InvalidByte)));
            } else {
                assert!(matches!(error, Error::Admission(())));
            }
        }
    }
}

#[test]
fn fragmented_host() {
    use core::slice;
    for value in [
        b"".as_slice(),
        b"office.example:443",
        b"%41%42.example:9",
        b"[2001:db8::1]:80",
        b"office:7x",
        b"office:7x:9",
        b"office%4z",
        b"[::g]",
        b"one two",
    ] {
        let wire = [b"hOsT: \t".as_slice(), value, b" \t\r\n"].concat();
        let expected = Known::Host.apply(
            &mut Fields::default(),
            &mut Flags::default(),
            value,
            Version::Eleven,
        );
        for split in 1..wire.len() {
            let mut cursor = Cursor::fields(1);
            let mut fields = Fields::default();
            let mut flags = Flags::default();
            assert!(
                cursor
                    .scan::<(), (), false>(
                        &mut (),
                        &mut (),
                        &mut fields,
                        &mut flags,
                        &wire[..split],
                        Version::Eleven,
                    )
                    .expect("partial field")
                    .is_none()
            );
            let (lf, rest) = wire[split..].split_last().expect("field suffix");
            for byte in rest {
                assert!(matches!(
                    cursor.read(&mut slice::from_ref(byte)),
                    Ok(Progress::More)
                ));
            }
            let Ok(Progress::Field(line)) = cursor.read(&mut slice::from_ref(lf)) else {
                panic!("expected field");
            };
            assert_eq!(line.wire_end(), wire.len());
            let entry = line.bind(&wire).expect("complete field");
            let result = entry.apply::<(), (), false>(
                &mut (),
                &mut (),
                &mut fields,
                &mut flags,
                Version::Eleven,
            );
            let actual = match result {
                Ok(()) => Ok(()),
                Err(Error::Field { cause, .. }) => Err(cause),
                Err(other) => panic!("{other:?}"),
            };
            assert_eq!(actual, expected, "authority {value:?}, split {split}");
        }
    }
}

#[test]
fn rebound_host_is_checked() {
    let mut cursor = Cursor::fields(1);
    let mut fields = Fields::default();
    let mut flags = Flags::default();
    cursor
        .scan::<(), (), false>(
            &mut (),
            &mut (),
            &mut fields,
            &mut flags,
            b"Host: good",
            Version::Eleven,
        )
        .expect("partial");
    let mut rest = b":80\r\nNext:".as_slice();
    let Progress::Field(line) = cursor.read(&mut rest).expect("line") else {
        panic!("field")
    };
    assert_eq!(rest, b"Next:");
    let actual = line
        .bind(b"Host: ba@d:80\r\n")
        .expect("same extent")
        .apply::<(), (), false>(&mut (), &mut (), &mut fields, &mut flags, Version::Eleven);
    assert!(matches!(
        actual,
        Err(Error::Field {
            cause: head::Error::Host(HostError::Authority(sark_http::uri::Error::InvalidHost)),
            ..
        })
    ));
}

#[test]
fn authority_has_no_alloc() {
    let (frame, alloc) = Tracker::count(|| {
        let mut scan = Fields::default();
        let mut flags = Flags::default();
        Known::Host
            .apply(&mut scan, &mut flags, AUTHORITY, Version::Eleven)
            .expect("valid host");
        let target = target::Target::parse(b"GET", AUTHORITY_TARGET).expect("origin");
        scan.admit_target(target, Version::Eleven, target::Policy::Require)
            .expect("required authority")
            .body()
    });

    assert_eq!(frame, RequestBody::Empty);
    assert_eq!(alloc, 0);
}
