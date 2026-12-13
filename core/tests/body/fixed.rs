use std::mem;

use sark_core::http::{
    field,
    payload::{
        fixed,
        response::{Body, Content, Method, status::Code},
    },
};

#[test]
fn is_one_slice() {
    assert_eq!(
        mem::size_of::<fixed::Body>(),
        mem::size_of::<&'static [u8]>()
    );
    let body = fixed::Body::new(b"static");
    assert_eq!(body.as_slice(), b"static");
    let prepared = <_ as Body<'_>>::try_prepare(body)
        .expect("static response")
        .expect("nonempty body");
    assert_eq!(prepared.as_ref(), b"static");
}

#[test]
fn sized_response_framing() {
    let length = Some(field::Entry::fixed_len::<3>());
    let full = b"abc".as_slice();
    let empty = b"".as_slice();
    for (method, status, field, bytes) in [
        (Method::Other, Code::OK, length, full),
        (Method::Head, Code::OK, length, empty),
        (Method::Other, Code::NOT_MODIFIED, length, empty),
        (Method::Other, Code::NO_CONTENT, None, empty),
        (Method::Other, Code::RESET_CONTENT, None, empty),
        (Method::Head, Code::RESET_CONTENT, None, empty),
        (Method::Connect, Code::NO_CONTENT, None, full),
    ] {
        let (header, body) = Content::new(method, status.as_u16()).sized_static(status, b"abc");
        assert_eq!((header, body.as_slice()), (field, bytes));
    }
}
