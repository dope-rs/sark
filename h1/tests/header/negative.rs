use sark_core::http::{
    h1::framing::ResponseBody,
    payload::response::{Method, status::Code},
};
use sark_h1::http::codec::decode::response::Decoder;

#[test]
fn body_framing() {
    use Method::{Head, Other};
    use ResponseBody::{Chunked, Fixed, None, UntilEof};

    let fixed: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
    for (method, raw, status, body) in [
        (Other, fixed, Code::OK, Fixed(5)),
        (Head, fixed, Code::OK, None),
        (
            Other,
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
            Code::OK,
            Chunked,
        ),
        (Other, b"HTTP/1.1 200 OK\r\n\r\n", Code::OK, UntilEof),
        (
            Other,
            b"HTTP/1.1 204 No Content\r\n\r\n",
            Code::NO_CONTENT,
            None,
        ),
        (
            Other,
            b"HTTP/1.1 304 Not Modified\r\n\r\n",
            Code::NOT_MODIFIED,
            None,
        ),
        (
            Other,
            b"HTTP/1.1 100 Continue\r\n\r\n",
            Code::CONTINUE,
            None,
        ),
    ] {
        let head = Decoder::new(method)
            .collect(raw)
            .expect("response must decode")
            .expect("complete head");
        assert!(head.status == status && head.payload == body, "{raw:?}");
        if raw == fixed {
            assert!(head.fields.iter().next().is_some());
            assert_eq!(&raw[head.header_len.get() as usize..], b"hello");
        }
    }
}

#[test]
fn incomplete_head_pending() {
    for raw in [b"HTTP/1.1 200 OK\r\n".as_slice(), b""] {
        assert!(matches!(Decoder::new(Method::Other).collect(raw), Ok(None)));
    }
}
