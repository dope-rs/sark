use sark_core::http::h1::head::line::{Response, Version};

#[test]
fn borrows_reason() {
    let head = b"HTTP/1.1 204 No Content\r\nDate: now\r\n\r\n";
    let raw = b"HTTP/1.0 599 extension\tstatus\r\n";
    for end in 0..raw.len() {
        assert!(
            matches!(Response::parse(&raw[..end]), Ok(None)),
            "prefix {end}"
        );
    }
    let tail = b"Date: now\r\n\r\n".as_slice();
    for (wire, version, code, reason, rest) in [
        (
            head.as_slice(),
            Version::Eleven,
            204,
            b"No Content".as_slice(),
            tail,
        ),
        (raw, Version::Ten, 599, b"extension\tstatus", b""),
    ] {
        let line = Response::parse(wire).expect("valid").expect("complete");
        assert!(line.version() == version);
        assert_eq!(line.status().as_u16(), code);
        assert_eq!(line.reason(), reason);
        assert_eq!(&wire[line.end()..], rest);
    }
}

#[test]
fn rejects_malformed() {
    for raw in [
        b"HTTP/2.0 200 OK\r\n".as_slice(),
        b"HTTP/1.1 099 Low\r\n",
        b"HTTP/1.1 600 High\r\n",
        b"HTTP/1.1 abc Nope\r\n",
        b"HTTP/1.1 200\r\n",
        b"HTTP/1.1 200 Bad\x7fReason\r\n",
        b"HTTP/1.1 200 OK\rx",
    ] {
        assert!(Response::parse(raw).is_err(), "{raw:?}");
    }
}
