use crate::common::protocol::Session;
pub mod common;

use common::protocol::session::Frame;
use sark_core::manifold::stream::Boundary;
use sark_h2::{ServerRole, conn::Error, frame::Block};
use sark_http::field::metadata::{hpack::decode, integer::Overflow};

#[test]
fn rejects_split_huffman() {
    let encoded = [0x00, 0x01, b'x', 0x84, 0xff, 0xff, 0xff, 0xff];
    for split in 0..=encoded.len() {
        let mut conn = Session::<ServerRole>::try_connect().expect("connection");
        let first = Frame::new(1, &encoded[..split])
            .try_headers(Boundary::End, Block::More)
            .expect("HEADERS");
        let last = Frame::new(1, &encoded[split..])
            .try_continue(Block::End)
            .expect("CONTINUATION");
        let result = conn
            .ingress()
            .ingest(&first)
            .and_then(|()| conn.ingress().ingest(&last));
        assert_eq!(
            result,
            Err(Error::Hpack(decode::Error::Encoding {
                consumed: if split == encoded.len() {
                    3
                } else {
                    7 - split.max(4)
                },
                decoded: 0,
            })),
            "split at {split}"
        );
        assert!(conn.ingress().poll_event().is_none());
    }
}

#[test]
fn rejects_incomplete() {
    for encoded in [
        &[0xff][..],
        &[0x40][..],
        &[0x40, 0x03, b'a'][..],
        &[0x40, 0x01, b'a'][..],
        &[0x40, 0x01, b'a', 0x03, b'b'][..],
        &[0x40, 0x01, b'a', 0x81][..],
    ] {
        let mut conn = Session::<ServerRole>::try_connect().expect("connection");
        let frame = Frame::new(1, encoded)
            .try_headers(Boundary::End, Block::End)
            .expect("HEADERS");
        assert!(
            matches!(
                conn.ingress().ingest(&frame),
                Err(Error::Hpack(decode::Error::NeedMore))
            ),
            "{encoded:02x?}"
        );
        assert!(conn.ingress().poll_event().is_none());
    }
}

#[test]
fn rejects_split_overflow() {
    let mut encoded = [0x80; 11];
    encoded[0] = 0x3f;
    encoded[10] = 0x02;
    for split in 0..=encoded.len() {
        let mut conn = Session::<ServerRole>::try_connect().expect("connection");
        let first = Frame::new(1, &encoded[..split])
            .try_headers(Boundary::End, Block::More)
            .expect("HEADERS");
        let last = Frame::new(1, &encoded[split..])
            .try_continue(Block::End)
            .expect("CONTINUATION");
        let result = conn
            .ingress()
            .ingest(&first)
            .and_then(|()| conn.ingress().ingest(&last));
        assert!(
            matches!(
                result,
                Err(Error::Hpack(decode::Error::BadInteger(Overflow {
                    value: 31,
                    shift: 63,
                    byte: 2
                })))
            ),
            "split at {split}"
        );
        assert!(conn.ingress().poll_event().is_none());
    }
}
