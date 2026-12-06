use crate::common::protocol::Session;
pub mod common;

use common::protocol::session::Frame;
use sark_core::manifold::stream::Boundary;
use sark_h2::{conn::Error, frame::Block};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::hpack::decode;
use sark_http::field::metadata::integer::PrefixedInt;

#[test]
fn rejects_huge_lengths() {
    let cases: [u64; 8] = [
        u64::MAX,
        u64::MAX - 1,
        u64::MAX - 6,
        u64::MAX - 11,
        0xFFFF_FFFF_FFFF_FFFA,
        0x8000_0000_0000_0000,
        0xFFFF_FFFF_0000_0000,
        0x0000_0001_0000_0000,
    ];
    for &len in &cases {
        let mut bytes = vec![0x00u8];
        assert!(
            PrefixedInt::<7>::new(len)
                .try_encode(0x00, &mut bytes)
                .is_ok()
        );
        bytes.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
        let mut conn = Session::<Plan>::try_connect().expect("connection");
        let frame = Frame::new(1, &bytes)
            .try_headers(Boundary::End, Block::End)
            .expect("HEADERS");
        let res = conn.ingress().ingest(&frame);
        assert!(
            res.is_err(),
            "len={len:#x} must be a clean error, not a panic"
        );
        assert!(conn.next_event().is_none());
    }
}

#[test]
fn rejects_large_length() {
    let mut bytes = vec![0x00u8];
    assert!(
        PrefixedInt::<7>::new((1u64 << 24) + 1)
            .try_encode(0x00, &mut bytes)
            .is_ok()
    );
    bytes.extend_from_slice(&[0u8; 16]);
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let frame = Frame::new(1, &bytes)
        .try_headers(Boundary::End, Block::End)
        .expect("HEADERS");
    let result = conn.ingress().ingest(&frame);
    assert!(matches!(
        result,
        Err(Error::Hpack(decode::Error::BadString))
    ));
    assert!(conn.next_event().is_none());
}
