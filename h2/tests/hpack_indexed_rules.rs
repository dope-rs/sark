use crate::common::protocol::Session;
pub mod common;

use common::protocol::session::Frame;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::event::Event,
    frame::{Block, numbers::ErrorCode, payload::Payload},
};
use sark_http::field::metadata::block::Plan;

type Field = (Vec<u8>, Vec<u8>);

fn outcomes(blocks: &[&[u8]]) -> (Vec<Vec<Field>>, Vec<(u32, ErrorCode)>) {
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let mut heads = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let stream = index as u32 * 2 + 1;
        Session::new(&mut conn)
            .try_feed(Frame::new(stream, block).try_headers(Boundary::End, Block::End))
            .expect("HEADERS");
        match Session::new(&mut conn).try_event().expect("decode input") {
            Some(Event::Head { head, .. }) => {
                let (fields, _, _) = head.into_parts();
                heads.push(
                    fields
                        .iter()
                        .map(|field| (field.name.to_vec(), field.value.to_vec()))
                        .collect(),
                );
            }
            Some(_) => panic!("unexpected event"),
            None => heads.push(Vec::new()),
        }
    }
    let mut resets = Vec::new();
    let mut out = conn.protocol().output().0;
    while !out.is_empty() {
        let (frame, consumed) = Payload::parse(out).expect("output frame");
        if let Payload::RstStream(reset) = frame {
            resets.push((reset.stream_id().into_u32(), reset.error()));
        }
        out = &out[consumed..];
    }
    (heads, resets)
}

fn is_listed(head: &[Field], name: &[u8], value: &[u8]) -> bool {
    head.iter().any(|field| field.0 == name && field.1 == value)
}

fn literal(prefix: u8, name: &[u8]) -> Vec<u8> {
    let mut block = vec![0x82, 0x86, 0x84, prefix, name.len() as u8];
    block.extend_from_slice(name);
    block.extend_from_slice(&[0x01, b'x']);
    block
}

#[test]
fn repeats_indexed_block() {
    let insert = |name: &[u8; 3], value: &[u8; 3]| {
        let mut block = vec![0x82, 0x86, 0x84, 0x40, 0x03];
        block.extend_from_slice(name);
        block.push(0x03);
        block.extend_from_slice(value);
        block
    };
    let first = insert(b"aaa", b"AAA");
    let second = insert(b"bbb", b"BBB");
    let same = [0x82, 0x86, 0x84, 0xbe];
    let (heads, resets) = outcomes(&[
        &first,
        &same,
        &same,
        &same,
        &second,
        &same,
        &same,
        &[0x82, 0x86, 0x84, 0xbf],
        &[0x3f, 0x09, 0x82, 0x86, 0x84],
        &same,
        &same,
    ]);
    assert!(resets.is_empty());
    for head in &heads[..4] {
        assert!(is_listed(head, b"aaa", b"AAA") && !is_listed(head, b"bbb", b"BBB"));
        assert!(is_listed(head, b":path", b"/") && is_listed(head, b":method", b"GET"));
    }
    for head in &heads[4..7] {
        assert!(is_listed(head, b"bbb", b"BBB") && !is_listed(head, b"aaa", b"AAA"));
    }
    assert!(is_listed(&heads[7], b"aaa", b"AAA") && !is_listed(&heads[7], b"bbb", b"BBB"));
    assert!(!is_listed(&heads[8], b"bbb", b"BBB"));
    for head in &heads[9..] {
        assert!(is_listed(head, b"bbb", b"BBB") && !is_listed(head, b"aaa", b"AAA"));
    }
}

#[test]
fn rejects_late_pseudo() {
    let mut late = vec![0x82, 0x86, 0x40, 0x03, b'a', b'a', b'a', 0x01, b'x'];
    late.push(0x84);
    let (heads, resets) = outcomes(&[&late, &[0x82, 0x86, 0xbe, 0x84], &[0x82, 0x86, 0x84, 0xbe]]);
    assert!(heads[0].is_empty() && heads[1].is_empty());
    assert!(is_listed(&heads[2], b"aaa", b"x"));
    assert_eq!(
        resets,
        [(1, ErrorCode::ProtocolError), (3, ErrorCode::ProtocolError)]
    );
}

#[test]
fn rejects_duplicate_pseudo() {
    let blocks: [&[u8]; 5] = [
        &[0x82, 0x82, 0x86, 0x84],
        &[0x82, 0x86, 0x84, 0x84],
        &[0x82, 0x86, 0x86, 0x84],
        &[0x82, 0x86, 0x84, 0x41, 0x01, b'x', 0xbe],
        &[0x82, 0x86, 0x84, 0xbe, 0xbe],
    ];
    let (heads, resets) = outcomes(&blocks);
    assert!(heads.iter().all(Vec::is_empty));
    assert_eq!(
        resets,
        [1, 3, 5, 7, 9].map(|stream| (stream, ErrorCode::ProtocolError))
    );
}

#[test]
fn rejects_uppercase_names() {
    let (heads, resets) = outcomes(&[
        &literal(0x00, b"Aaa"),
        &literal(0x40, b"aaA"),
        &[0x82, 0x86, 0x84, 0xbe],
        &[0x82, 0x86, 0x84, 0xbe],
        &literal(0x40, b"aaa"),
        &[0x82, 0x86, 0x84, 0xbe],
    ]);
    assert!(heads[..4].iter().all(Vec::is_empty));
    assert!(is_listed(&heads[4], b"aaa", b"x") && is_listed(&heads[5], b"aaa", b"x"));
    assert_eq!(
        resets,
        [1, 3, 5, 7].map(|stream| (stream, ErrorCode::ProtocolError))
    );
}

#[test]
fn rejects_hop_fields() {
    let names: [&[u8]; 5] = [
        b"connection",
        b"keep-alive",
        b"proxy-connection",
        b"transfer-encoding",
        b"upgrade",
    ];
    for name in names {
        let (heads, resets) = outcomes(&[
            &literal(0x00, name),
            &literal(0x40, name),
            &[0x82, 0x86, 0x84, 0xbe],
            &[0x82, 0x86, 0x84, 0xbe],
            &[0x82, 0x86, 0x84],
        ]);
        assert!(heads[..4].iter().all(Vec::is_empty));
        assert!(is_listed(&heads[4], b":path", b"/"));
        assert_eq!(
            resets,
            [1, 3, 5, 7].map(|stream| (stream, ErrorCode::ProtocolError))
        );
    }
}
