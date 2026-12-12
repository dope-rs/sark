use sark_http::{
    h1::{codec::decode::response::Decoder, framing::ResponseBody},
    payload::response::{Method, status::Code},
};

#[test]
fn fixed_and_head() {
    let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
    for (method, body) in [
        (Method::Other, ResponseBody::Fixed(5)),
        (Method::Head, ResponseBody::None),
    ] {
        let head = Decoder::new(method)
            .collect(raw)
            .expect("response must decode")
            .expect("complete head");
        assert!(head.status == Code::OK && head.payload == body);
        assert!(!head.fields.is_empty());
        assert_eq!(&raw[head.header_len.get() as usize..], b"hello");
    }
}

#[test]
fn body_framing() {
    use ResponseBody::{Chunked, None, UntilEof};

    for (raw, status, body) in [
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".as_slice(),
            Code::OK,
            Chunked,
        ),
        (b"HTTP/1.1 200 OK\r\n\r\n", Code::OK, UntilEof),
        (b"HTTP/1.1 204 No Content\r\n\r\n", Code::NO_CONTENT, None),
        (
            b"HTTP/1.1 304 Not Modified\r\n\r\n",
            Code::NOT_MODIFIED,
            None,
        ),
        (b"HTTP/1.1 100 Continue\r\n\r\n", Code::CONTINUE, None),
    ] {
        let head = Decoder::new(Method::Other)
            .collect(raw)
            .expect("response must decode")
            .expect("complete head");
        assert!(head.status == status && head.payload == body, "{raw:?}");
    }
}

#[test]
fn incomplete_head_pending() {
    for raw in [b"HTTP/1.1 200 OK\r\n".as_slice(), b""] {
        assert!(matches!(Decoder::new(Method::Other).collect(raw), Ok(None)));
    }
}
