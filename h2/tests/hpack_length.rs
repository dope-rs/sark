pub mod common;

use std::num::NonZero;

use common::{capacity::Fragments, protocol::Session};
use sark_core::manifold::stream::Boundary;
use sark_h2::{conn::Error, stream::Id};
use sark_http::field::metadata::{block::Plan, hpack::decode, integer::PrefixedInt};

#[test]
fn rejects_large_length() {
    let huge = [
        u64::MAX,
        u64::MAX - 1,
        u64::MAX - 6,
        u64::MAX - 11,
        0xFFFF_FFFF_FFFF_FFFA,
        0x8000_0000_0000_0000,
        0xFFFF_FFFF_0000_0000,
        0x0000_0001_0000_0000,
    ];
    let over_cap = [(1u64 << 24) + 1];
    for (prefix, lengths, trailing, chunk) in [
        (
            b"\x00".as_slice(),
            huge.as_slice(),
            b"\xaa\xbb\xcc".as_slice(),
            NonZero::<usize>::MAX,
        ),
        (b"\x00", &over_cap, &[0; 16], NonZero::<usize>::MAX),
        (b"\x40\x01x", &over_cap, &[], NonZero::<usize>::MIN),
    ] {
        for &len in lengths {
            let mut bytes = prefix.to_vec();
            PrefixedInt::<7>::new(len)
                .try_encode(0, &mut bytes)
                .expect("encode length");
            bytes.extend_from_slice(trailing);
            let frames = Fragments::new(Id::FIRST_CLIENT, Boundary::End, &bytes)
                .try_split(chunk)
                .expect("header fragments");
            let mut conn = Session::<Plan>::try_connect().expect("connection");
            let result = frames
                .iter()
                .try_for_each(|frame| conn.ingress().ingest(frame).map(|_| ()));
            assert_eq!(
                result,
                Err(Error::Hpack(decode::Error::BadString)),
                "length {len:#x}"
            );
            assert!(conn.next_event().is_none());
        }
    }
}
