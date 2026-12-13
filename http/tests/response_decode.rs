pub mod common;

use common::{
    head::CONNECT_RESPONSES,
    response::{coding, headers},
};
use dope_test::alloc::Tracker;
use sark_http::{
    field::Value,
    h1::{
        codec::decode::response::Decoder,
        head::{Limit, response::State},
    },
    payload::response::{Method, Response, status::Code},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn typed_connect_transition() {
    use sark_http::h1::{codec::decode::response::Error, framing};

    let wire = CONNECT_RESPONSES[1];
    assert!(matches!(
        Decoder::new(Method::Connect).scan(wire, wire.len()),
        Err(Error::Framing(
            framing::Error::SuccessfulConnectIsTransition
        ))
    ));
}

#[test]
fn body_allocation_failures() {
    use sark_http::h1::codec::decode::response::Error;

    let decoder = Decoder::new(Method::Other);
    assert!(matches!(
        Tracker::fail_after(0, || decoder.finish(headers::EOF_BODY)),
        Err(Error::Allocation(o3::alloc::Exhausted))
    ));
}

#[test]
fn header_input_errors() {
    use sark_http::{
        field::{Error::InvalidByte, storage::Error::Syntax},
        payload::response::headers::list::{Error, List},
    };

    let mut list = List::new();
    let bad = Syntax(InvalidByte {
        index: 1,
        byte: b' ',
    });
    assert!(matches!(list.try_push(b"x bad", b"ok"), Err(Error::Name(e)) if e == bad));
    let bad = Syntax(InvalidByte {
        index: 1,
        byte: b'\n',
    });
    assert!(matches!(list.try_push(b"host", b"x\n"), Err(Error::Value(e)) if e == bad));
    assert!(list.is_empty());
}

#[test]
fn header_allocation_fails() {
    use sark_http::payload::response::headers::list::{self, List};

    let mut list = List::new();
    assert!(matches!(
        Tracker::fail_after(1, || list.try_push(b"content-type", headers::OPAQUE)),
        Err(list::Error::Allocation(o3::alloc::Error::Exhausted))
    ));
    assert!(list.is_empty());
}

#[test]
fn constructors_keep_parts() {
    let resp = Response::new(Code::OK);

    assert_eq!(resp.status(), Code::OK);

    let resp = Response::new(Code::CREATED).with_body(b"Created resource".to_vec());

    assert_eq!(resp.status(), Code::CREATED);
    assert_eq!(resp.body().as_slice(), b"Created resource");
}

#[test]
fn trailers_stay_separate() {
    let decoder = Decoder::new(Method::Other);
    let wire = headers::TRAILERS.to_vec();
    let complete = decoder.decode(&wire).expect("decode").expect("complete");
    let finished = decoder.finish(&wire).expect("finish");
    drop(wire);
    for response in [complete, finished] {
        assert_eq!(
            response.headers().get("x-head").map(Value::as_bytes),
            Some(b"head".as_slice())
        );
        assert!(response.headers().get("x-tail").is_none());
        assert_eq!(
            response.trailers().get("x-tail").map(Value::as_bytes),
            Some(headers::OPAQUE)
        );
    }
}

#[test]
fn header_repeats_preserved() {
    let response = Decoder::new(Method::Other)
        .decode(headers::REPEATED)
        .expect("response must decode")
        .expect("test input must be complete");
    let fields = response.headers();
    assert_eq!(fields.len(), 3);
    let entries = fields
        .iter()
        .map(|(name, value)| (name.as_bytes(), value.as_bytes()));
    assert!(entries.eq([
        (b"set-cookie".as_slice(), b"a=1".as_slice()),
        (b"set-cookie", headers::OPAQUE),
        (b"content-length", b"0"),
    ]));
    assert_eq!(
        fields.get("Set-Cookie").map(Value::as_bytes),
        Some(b"a=1".as_slice())
    );
}

#[test]
fn status_code() {
    let response = Decoder::new(Method::Other)
        .decode(headers::STATUS)
        .expect("response must decode")
        .expect("test input must be complete");
    assert_eq!(response.status().as_u16(), 599);
}

#[test]
fn coding_fragments() {
    for (wire, expected) in coding::CASES {
        let mut source = State::new(Vec::new(), Method::Other, Limit::RESPONSE);
        for end in 0..wire.len() {
            let head = source.scan().expect("partial head");
            assert!(head.is_none());
            source.try_extend(&wire[end..=end]).expect("append byte");
        }
        let admitted = source
            .scan()
            .expect("response head")
            .expect("complete head")
            .admit()
            .expect("response framing");
        assert_eq!(admitted.coding(), expected);
    }
}
