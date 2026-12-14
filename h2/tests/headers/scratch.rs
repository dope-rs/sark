use crate::common::hpack::{GET, INDEXED_AUTHORITY, MISSING_INDEXED_NAME, bound::Literal};
use crate::common::protocol::Session;
use crate::common::protocol::session::Frame;
use dope_test::alloc::Tracker;
use o3::{alloc, buffer::storage::Shared};
use sark_core::http::field::metadata::{
    block::Plan, hpack::decode, map::record::Entry, strings::Encoding,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::hpack::encode::{self, Encoder, Mode};
use sark_h2::{conn::Error, frame::Block};

#[test]
fn encoder_alloc_error() {
    let mut encoder = Encoder::try_new(0).expect("encoder");
    let mut output = Vec::new();
    let headers = [Entry::new(b":method", b"GET")];
    let result = Tracker::fail_after(0, || encoder.try_encode(headers, &mut output));
    assert_eq!(result, Err(encode::Error::Write(alloc::Error::Exhausted)));
    assert!(output.is_empty());
    encoder.try_encode(headers, &mut output).expect("retry");
    assert_eq!(output, [0x82]);
}

#[test]
fn encoder_alloc_rollback() {
    let fields = [
        Entry::new(b"c", b"3"),
        Entry::new(b"d", b"4"),
        Entry::new(b":method", b"GET"),
    ];
    for (capacity, consumed) in [(1, 0), (10, 2)] {
        let mut encoder = Encoder::try_new(4096).expect("encoder");
        let mut clean = Encoder::try_new(4096).expect("clean encoder");
        for encoder in [&mut encoder, &mut clean] {
            encoder.set_mode(Mode::Plain);
            encoder.set_max_size(64);
            encoder.set_max_size(128);
        }
        let mut output = Vec::with_capacity(capacity);
        output.push(0xaa);
        let mut visited = 0;
        let headers = fields.into_iter().inspect(|_| visited += 1);
        let result = Tracker::fail_after(0, || encoder.try_encode(headers, &mut output));
        assert_eq!(result, Err(encode::Error::Write(alloc::Error::Exhausted)));
        assert_eq!(output, [0xaa]);
        assert_eq!(visited, consumed);
        let mut expected = vec![0xaa];
        clean
            .try_encode(fields, &mut expected)
            .expect("clean block");
        encoder.try_encode(fields, &mut output).expect("retry");
        assert_eq!(output, expected);
    }
}

#[test]
fn continuation_failures() {
    let huffman = Literal(GET[3])
        .try_encode(false, Encoding::Huffman)
        .expect("huffman");
    let plain = Literal(GET[3])
        .try_encode(false, Encoding::Plain)
        .expect("literal");
    let fail = decode::Error::Allocation(alloc::Error::Exhausted);
    for (first, wire, chunks, expected) in [
        (
            b"".as_slice(),
            huffman.as_slice(),
            &[huffman.len()][..],
            fail,
        ),
        (b"", plain.as_slice(), &[3], fail),
        (
            b"\x04\x81\x63",
            b"\x01\x82\x1f\xff",
            &[4],
            decode::Error::Encoding {
                consumed: 2,
                decoded: 1,
            },
        ),
        (
            b"\x20",
            INDEXED_AUTHORITY,
            &[INDEXED_AUTHORITY.len(), 1],
            fail,
        ),
        (
            b"\x3f\x03",
            INDEXED_AUTHORITY,
            &[INDEXED_AUTHORITY.len(), 1],
            fail,
        ),
        (
            b"",
            MISSING_INDEXED_NAME,
            &[MISSING_INDEXED_NAME.len(), 1],
            decode::Error::BadIndex,
        ),
    ] {
        for &chunk in chunks {
            let mut conn = Session::<Plan>::try_connect().expect("connection");
            Session::new(&mut conn)
                .assert_feed(Frame::new(1, first).try_headers(Boundary::End, Block::More));
            assert!(conn.next_event().is_none());
            let end = if chunk == wire.len() {
                Block::End
            } else {
                Block::More
            };
            let part = Frame::new(1, &wire[..chunk])
                .try_continue(end)
                .expect("continuation");
            let owner = Shared::try_copy(&part).expect("owner");
            let result = Tracker::fail_after(0, || conn.ingress().ingest(owner));
            assert_eq!(result, Err(Error::Hpack(expected)));
        }
    }
}
