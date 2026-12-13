use std::ops::ControlFlow;

use sark_core::http::field::metadata::block::Response;
use sark_core::manifold::{client::io::Output, stream::Boundary};
use sark_h2::{
    conn::{config::Config, machine::Connection},
    frame::{
        HEADER_LEN,
        layout::Header,
        numbers::{Flags, Length, Type},
    },
};

#[test]
fn emits_one_frame() {
    let mut conn = Connection::<Response>::try_new().expect("client allocation");
    conn.consume(usize::MAX);
    let stream = conn.egress().request([], Boundary::More);
    let stream = stream.expect("request head");
    let empty = Header {
        length: Length::ZERO,
        kind: Type::Headers,
        flags: Flags(Flags::END_HEADERS),
        stream_id: stream,
    };
    assert_eq!(conn.protocol().output().0, empty.wire_bytes());
    conn.consume(usize::MAX);

    let written = conn
        .egress()
        .try_parts(stream, b"header", b"payload", Boundary::End);
    assert!(matches!(written, Ok(ControlFlow::Continue(13))));

    let out = conn.protocol().output().0;
    let header = Header::parse(out).expect("encoded frame header");
    assert!((header.kind) == (Type::Data));
    assert_eq!(header.length.into_u32(), 13);
    assert!(header.flags.contains(Flags::END_STREAM));
    assert_eq!(&out[HEADER_LEN..], b"headerpayload");

    let tail = out[5..].to_vec();
    conn.consume(5);
    assert_eq!(conn.protocol().output().0, tail);
}

#[test]
fn keeps_admitted_prefix() {
    for (first, second, expected, end) in [
        (
            b"abcdefgh".as_slice(),
            b"ij".as_slice(),
            b"abcde".as_slice(),
            false,
        ),
        (
            b"ab".as_slice(),
            b"cdefg".as_slice(),
            b"abcde".as_slice(),
            false,
        ),
        (b"".as_slice(), b"abc".as_slice(), b"abc".as_slice(), true),
        (b"".as_slice(), b"".as_slice(), b"".as_slice(), true),
    ] {
        let mut conn = Connection::<Response>::with_config(Config {
            outbound_capacity: 82,
            ..Config::default()
        })
        .expect("client allocation");
        conn.consume(usize::MAX);
        let stream = conn
            .egress()
            .request([], Boundary::More)
            .expect("request head");
        conn.consume(usize::MAX);
        for _ in 0..4 {
            conn.ping([0; 8]).expect("reserve output");
        }
        let credit = conn.state().flow().send_window().value();
        let outcome = conn
            .egress()
            .try_parts(stream, first, second, Boundary::End)
            .expect("bounded DATA");
        assert_eq!(outcome, ControlFlow::Continue(expected.len()));
        conn.consume(68);
        let mut wire = [0; HEADER_LEN + 5];
        let written = HEADER_LEN + expected.len();
        assert!(matches!(conn.take_write(&mut wire), Ok(Output::Buffered(n)) if n == written));
        let header = Header::parse(&wire[..written]).expect("DATA header");
        assert_eq!(header.length.into_usize(), expected.len());
        assert_eq!(header.flags.contains(Flags::END_STREAM), end);
        assert_eq!(&wire[HEADER_LEN..written], expected);
        assert_eq!(
            conn.state().flow().send_window().value(),
            credit - expected.len() as i32
        );
        assert_eq!(
            conn.state()
                .streams()
                .get(stream)
                .map(|(_, value)| value.send_window())
                .map(|window| window.value()),
            Some(credit - expected.len() as i32)
        );
    }
}
