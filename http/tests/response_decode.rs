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
    let response = Decoder::new(Method::Other)
        .decode(headers::TRAILERS)
        .expect("response must decode")
        .expect("test input must be complete");
    assert_eq!(
        response.headers().get("x-head").map(Value::as_bytes),
        Some(b"head".as_slice()),
    );
    assert!(!response.headers().contains_key("x-tail"));
    assert_eq!(
        response.trailers().get("x-tail").map(Value::as_bytes),
        Some(headers::OPAQUE),
    );
}

#[test]
fn header_repeats_preserved() {
    let response = Decoder::new(Method::Other)
        .decode(headers::REPEATED)
        .expect("response must decode")
        .expect("test input must be complete");
    let cookies: Vec<_> = response
        .headers()
        .iter()
        .filter(|entry| entry.0.as_ref() == b"set-cookie")
        .map(|entry| entry.1.as_bytes())
        .collect();

    assert_eq!(cookies, [b"a=1".as_slice(), headers::OPAQUE]);
    assert_eq!(
        response.headers().get("Set-Cookie").map(Value::as_bytes),
        Some(b"a=1".as_slice())
    );
    assert_eq!(response.headers().len(), 3);
    let names: Vec<_> = response
        .headers()
        .iter()
        .map(|(name, _)| name.as_ref())
        .collect();
    assert_eq!(
        names,
        [
            b"set-cookie".as_slice(),
            b"set-cookie",
            b"content-length"
        ]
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
fn decoded_headers_own_data() {
    let response = {
        let wire = headers::TRAILERS.to_vec();
        Decoder::new(Method::Other)
            .finish(&wire)
            .expect("complete owned response")
    };
    assert_eq!(
        response.headers().get("x-head").map(Value::as_bytes),
        Some(b"head".as_slice())
    );
    assert_eq!(
        response.trailers().get("x-tail").map(Value::as_bytes),
        Some(headers::OPAQUE)
    );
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
