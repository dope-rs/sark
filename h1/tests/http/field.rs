use sark_core::http::{
    field::text::IntError,
    h1::{
        field::{self, expect},
        framing,
        head::line::Version,
    },
};
use sark_h1::http;

#[test]
fn length_bounds() {
    for (raw, cause) in [
        (b"".as_slice(), IntError::Empty),
        (b"184467440737095516160", IntError::Overflow),
        (b"42, 42", IntError::InvalidByte),
    ] {
        assert_eq!(
            framing::Fields::default().try_length(raw).err(),
            Some(field::Error::InvalidContentLength(cause))
        );
    }
}

#[test]
fn request_fields() {
    assert_eq!(http::CONTINUE_100, b"HTTP/1.1 100 Continue\r\n\r\n");

    let expect = expect::State::default().push(b"100-Continue");
    assert!(expect.push(b"100-continue") == expect);
    assert!(expect.push(b" , ") == expect);

    let conn = (field::Connection::default().try_push(b"keep-alive, Upgrade, CLOSE, x-extension"))
        .expect("test operation must succeed");
    assert!(conn.is_keep());
    assert!(conn.is_upgrade());
    assert!(conn.is_close());

    for (value, index, byte) in [
        (b"close, bad token".as_slice(), 10, b' '),
        (b",\t, \tbad token,", 8, b' '),
        (b", \t,\xff", 4, 0xff),
    ] {
        assert!(
            field::Connection::default().try_push(value) == Err(field::TokenError { index, byte })
        );
    }
}

#[test]
fn response_control() {
    use Version::{Eleven, Ten};
    use framing::ResponseBody;

    let fixed = ResponseBody::Fixed(0);
    let plain = field::Connection::default();
    let persist = plain.try_push(b"keep-alive").expect("keep");
    let close = plain.try_push(b"keep-alive, close").expect("close");
    let upgrade = plain.try_push(b"upgrade").expect("upgrade");
    for (version, status, body, conn, reuse) in [
        (Eleven, 200, fixed, plain, true),
        (Ten, 200, fixed, plain, false),
        (Ten, 200, fixed, persist, true),
        (Eleven, 200, fixed, close, false),
        (Eleven, 200, fixed, upgrade, false),
        (Eleven, 101, ResponseBody::None, persist, false),
        (Eleven, 200, ResponseBody::UntilEof, plain, false),
    ] {
        let control =
            framing::Control::new(version, status, body, conn, field::KeepAlive::default());
        assert_eq!(control.is_reusable(), reuse);
        assert_eq!(control.timeout(), None);
    }
}

#[test]
fn transfer_order() {
    let coding =
        (field::Transfer::default().parse(b"gzip; level=9")).expect("test operation must succeed");
    let coding =
        (coding.parse(b"custom; note=\"a,b\", chunked")).expect("test operation must succeed");
    assert!(coding.framing() == framing::Transfer::Chunked);
    assert!(coding.parse(b"gzip") == Err(field::value::Error::InvalidOrdering));

    use field::value::Error;
    let invalid = field::Transfer::default();
    for (raw, cause) in [
        (b"chunked, gzip".as_slice(), Error::InvalidOrdering),
        (b"chunked, \t", Error::Empty),
        (b"chunked; \t", Error::Empty),
        (b"chunked; forbidden=yes", Error::InvalidByte),
    ] {
        assert_eq!(invalid.parse(raw).err(), Some(cause));
    }
    assert!(invalid.framing() == framing::Transfer::None);
}

#[test]
fn validates_second_host() {
    use sark_core::http::{
        field::head::Error::Host,
        h1::{
            field::Cursor,
            head::{Error, line::Request},
            target::HostError,
        },
        payload::response::Method,
        uri,
    };

    let first = b"GET / HTTP/1.1\r\nHost: a\r\n";
    for (tail, expected) in [
        (b"host: b:x\r".as_slice(), None),
        (
            b"host: b:x\r\n\r\n",
            Some(HostError::Authority(uri::Error::InvalidPort)),
        ),
        (b"host: b\r\n\r\n", Some(HostError::Duplicate)),
    ] {
        let wire = [first.as_slice(), tail].concat();
        let line = Request::parse(wire.as_slice())
            .expect("valid line")
            .expect("complete line");
        let result = Cursor::request::<(), (), (), false>(
            &line.request(),
            2,
            Method::Other,
            &mut (),
            &mut (),
        );
        match result {
            Err(None) => assert_eq!(expected, None),
            Err(Some(Error::Field {
                start,
                available: len,
                cause: Host(error),
            })) => assert_eq!(
                (start, len, Some(error)),
                (first.len(), tail.len(), expected)
            ),
            _ => panic!("second Host must be incomplete or rejected"),
        }
    }
}
