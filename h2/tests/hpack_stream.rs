use crate::common::protocol::Session;
pub mod common;

use common::protocol::session::Frame;
use sark_core::manifold::stream::Boundary;
use sark_h2::{conn::Error, frame::Block};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::{hpack::decode, integer::Overflow};

#[test]
fn split_errors() {
    for (prefix, value) in [
        (b"\x00\x01x\x84\xff\xff\xff\xff".as_slice(), None),
        (b"\x3f", Some(31)),
        (b"\x00\x7f", Some(127)),
        (b"\x40\x7f", Some(127)),
        (b"\x00\x01x\x7f", Some(127)),
        (b"\x40\x01x\x7f", Some(127)),
    ] {
        let mut storage = [0x80; 14];
        let encoded = if value.is_some() {
            let bytes = &mut storage[..prefix.len() + 10];
            bytes[..prefix.len()].copy_from_slice(prefix);
            bytes[prefix.len() + 9] = 2;
            &*bytes
        } else {
            prefix
        };
        for split in 0..=encoded.len() {
            let mut conn = Session::<Plan>::try_connect().expect("connection");
            let first = Frame::new(1, &encoded[..split])
                .try_headers(Boundary::End, Block::More)
                .expect("headers");
            let last = Frame::new(1, &encoded[split..])
                .try_continue(Block::End)
                .expect("continuation");
            let result = conn
                .ingress()
                .ingest(&first)
                .and_then(|_| conn.ingress().ingest(&last));
            let error = match value {
                Some(value) => decode::Error::BadInteger(Overflow {
                    value,
                    shift: 63,
                    byte: 2,
                }),
                None => decode::Error::Encoding {
                    consumed: if split == encoded.len() {
                        3
                    } else {
                        7 - split.max(4)
                    },
                    decoded: 0,
                },
            };
            assert_eq!(result, Err(Error::Hpack(error)), "{prefix:02x?} at {split}");
            assert!(conn.next_event().is_none());
        }
    }
}
