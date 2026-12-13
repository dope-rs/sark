use crate::common::{
    headers::Text,
    hpack::{Fields, GET, SHORTEST_LITERALS},
    protocol::{Session, session::Frame},
};
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::{
        field::{self, metadata::block::Plan},
        payload::response::status::Code,
    },
    literal,
};
use sark_h2::{frame, hpack::encode::Encoder};
use std::marker::PhantomData;

#[test]
fn shortest_literals() {
    let mut encoder = Encoder::try_new(0).expect("encoder");
    let mut output = Vec::new();
    for (field, expected) in SHORTEST_LITERALS {
        encoder.try_encode([field], &mut output).expect("literal");
        assert_eq!(output, expected);
        output.clear();
    }
}

#[test]
fn declared_hit() {
    let mut conn = Session::<Plan>::try_connect().expect("session");
    let request = Fields::new(&GET).try_encode().expect("request");
    let extra = field::Entry::new(
        literal!(field::Lower::try_header(b"x")),
        literal!(field::Value::try_bytes(b"z")),
    );
    for (stream, field, expected) in [
        (1, None, None),
        (3, None, Some(b"\x88\xbe".as_slice())),
        (5, Some(extra), Some(b"\x88\x40\x01x\x01z\xbf")),
    ] {
        let key = Frame::new(stream, &request)
            .try_accept(&mut conn, Boundary::End)
            .expect("GET");
        assert_eq!(key.id().into_u32(), stream);
        conn.consume(usize::MAX);
        let response = field::Response::new(Code::OK, (field, PhantomData::<Text>));
        conn.egress()
            .respond_key(key, response, Boundary::End)
            .expect("response");
        if let Some(bytes) = expected {
            assert_eq!(&conn.protocol().output().0[frame::HEADER_LEN..], bytes);
        }
    }
}
