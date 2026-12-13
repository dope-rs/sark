pub mod common;

use common::{
    headers::Text,
    hpack::{Fields, GET, SHORTEST_LITERALS},
    protocol::{Session, session::Frame},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::{frame, hpack::encode::Encoder, stream::Id};
use sark_http::{
    field::{self, metadata::block::Plan},
    literal,
    payload::response::status::Code,
};
use std::marker::PhantomData;

#[test]
fn shortest_literals() {
    let mut encoder = Encoder::try_new(0).expect("encoder");
    for (field, expected) in SHORTEST_LITERALS {
        let mut output = Vec::new();
        encoder.try_encode([field], &mut output).expect("literal");
        assert_eq!(output, expected);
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
    for stream in [1, 3, 5] {
        Session::new(&mut conn).assert_feed(
            Frame::new(stream, &request).try_headers(Boundary::End, frame::Block::End),
        );
        Session::new(&mut conn).assert_event();
        conn.consume(usize::MAX);
        let fields = ((stream == 5).then_some(extra), PhantomData::<Text>);
        conn.egress()
            .respond(
                Id::new(stream).expect("stream"),
                field::Response::new(Code::OK, fields),
                Boundary::End,
            )
            .expect("response");
        let block = &conn.protocol().output().0[frame::HEADER_LEN..];
        if stream == 3 {
            assert_eq!(block, [0x88, 0xbe]);
        } else if stream == 5 {
            assert_eq!(block, b"\x88\x40\x01x\x01z\xbf");
        }
    }
}
