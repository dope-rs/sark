use crate::common::protocol::Session;
pub mod common;

use common::protocol::session::Frame;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{Error, event::Event},
    frame::Block,
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::{hpack::decode, integer::PrefixedInt};

#[test]
fn evicts_oldest() {
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let mut bytes = Vec::new();
    assert!(
        PrefixedInt::<5>::new(80)
            .try_encode(0x20, &mut bytes)
            .is_ok()
    );
    bytes.extend_from_slice(&[
        0x82, 0x86, 0x84, 0x40, 0x03, b'a', b'a', b'a', 0x03, b'A', b'A', b'A', 0x40, 0x03, b'b',
        b'b', b'b', 0x03, b'B', b'B', b'B',
    ]);
    Session::new(&mut conn)
        .try_feed(Frame::new(1, &bytes).try_headers(Boundary::End, Block::End))
        .expect("first table entries");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::Head { .. })
    ));
    let next = Frame::new(
        3,
        &[
            0x82, 0x86, 0x84, 0x40, 0x03, b'c', b'c', b'c', 0x03, b'C', b'C', b'C',
        ],
    )
    .try_headers(Boundary::End, Block::End)
    .expect("HEADERS");
    let _ = conn.ingress().ingest(&next).expect("eviction");
    assert!(matches!(
        Session::new(&mut conn).try_event().expect("decode input"),
        Some(Event::Head { .. })
    ));
    Session::new(&mut conn)
        .try_feed(
            Frame::new(5, &[0x82, 0x86, 0x84, 0xbe, 0xbf]).try_headers(Boundary::End, Block::End),
        )
        .expect("remaining indexed fields");
    let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode head")
    else {
        panic!("head");
    };
    let (fields, _, _) = head.into_parts();
    assert!(
        fields
            .iter()
            .any(|field| field.name == b"ccc" && field.value == b"CCC")
    );
    assert!(
        fields
            .iter()
            .any(|field| field.name == b"bbb" && field.value == b"BBB")
    );
    let evicted = Frame::new(7, &[0x82, 0x86, 0x84, 0xc0])
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&evicted),
        Err(Error::Hpack(decode::Error::BadIndex))
    ));
}

#[test]
fn zero_update_clears() {
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let first = Frame::new(
        1,
        &[
            0x82, 0x86, 0x84, 0x40, 0x03, b'a', b'a', b'a', 0x03, b'A', b'A', b'A',
        ],
    )
    .try_headers(Boundary::End, Block::End)
    .expect("HEADERS");
    let _ = conn.ingress().ingest(&first).expect("indexed literal");
    let Some(Event::Head { head, .. }) = Session::new(&mut conn).try_event().expect("decode head")
    else {
        panic!("head");
    };
    let (fields, _, _) = head.into_parts();
    assert!(
        fields
            .iter()
            .any(|field| field.name == b"aaa" && field.value == b"AAA")
    );
    let cleared = Frame::new(3, &[0x20, 0x82, 0x86, 0x84, 0xbe])
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    assert!(matches!(
        conn.ingress().ingest(&cleared),
        Err(Error::Hpack(decode::Error::BadIndex))
    ));
}

#[test]
fn keeps_oversize_literals() {
    let wire = b"\x3f\x03\x82\x86\x84\x40\x01x\x03abc\x40\x03yyy\x01d";
    for split in [10, 15, wire.len()] {
        let mut conn = Session::<Plan>::try_connect().expect("connection");
        let chain = if split == wire.len() {
            Block::End
        } else {
            Block::More
        };
        Session::new(&mut conn)
            .try_feed(Frame::new(1, &wire[..split]).try_headers(Boundary::End, chain))
            .expect("HEADERS");
        if split != wire.len() {
            Session::new(&mut conn)
                .try_feed(Frame::new(1, &wire[split..]).try_continue(Block::End))
                .expect("CONTINUATION");
        }
        let Some(Event::Head { head, .. }) =
            Session::new(&mut conn).try_event().expect("decode head")
        else {
            panic!("head");
        };
        let (fields, _, _) = head.into_parts();
        assert!(
            fields
                .iter()
                .filter(|field| matches!(field.name, b"x" | b"yyy"))
                .map(|field| (field.name, field.value))
                .eq([(b"x".as_slice(), b"abc".as_slice()), (b"yyy", b"d")])
        );
    }
}
