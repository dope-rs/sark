use crate::common::protocol::Session;
use sark_http::field::metadata::strings::Encoding;
pub mod common;

use common::hpack::{GET, INDEXED_AUTHORITY, MISSING_INDEXED_NAME, bound::Literal};
use common::protocol::session::Frame;
use dope_test::alloc::Tracker;
use o3::{alloc, buffer::storage::Shared};
use sark_core::manifold::stream::Boundary;
use sark_h2::hpack::encode::{self, Encoder, Mode};
use sark_h2::{conn::Error, frame::Block};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::{hpack::decode, integer::PrefixedInt, map::record::Entry};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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
fn huffman_allocation_error() {
    let field = GET[3];
    let wire = Literal(field)
        .try_encode(false, Encoding::Huffman)
        .expect("literal");
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let first = Frame::new(1, &[])
        .try_headers(Boundary::End, Block::More)
        .expect("HEADERS");
    let _ = conn.ingress().ingest(&first).expect("header storage");
    assert!(conn.next_event().is_none());
    let last = Frame::new(1, &wire)
        .try_continue(Block::End)
        .expect("CONTINUATION");
    let owner = Shared::try_copy(&last).expect("input owner");
    let result = Tracker::fail_after(0, || conn.ingress().ingest(owner));
    assert!(matches!(
        result,
        Err(Error::Hpack(decode::Error::Allocation(
            alloc::Error::Exhausted
        )))
    ));
}

#[test]
fn fragment_alloc_error() {
    let field = GET[3];
    let wire = Literal(field)
        .try_encode(false, Encoding::Plain)
        .expect("plain literal");
    let mut conn = Session::<Plan>::try_connect().expect("connection");
    let first = Frame::new(1, &[])
        .try_headers(Boundary::End, Block::More)
        .expect("HEADERS");
    let _ = conn.ingress().ingest(&first).expect("header storage");
    assert!(conn.next_event().is_none());
    let part = Frame::new(1, &wire[..3])
        .try_continue(Block::More)
        .expect("CONTINUATION");
    let owner = Shared::try_copy(&part).expect("input owner");
    let result = Tracker::fail_after(0, || conn.ingress().ingest(owner));
    assert!(matches!(
        result,
        Err(Error::Hpack(decode::Error::Allocation(
            alloc::Error::Exhausted
        )))
    ));
}

#[test]
fn index_alloc_error() {
    for capacity in [0, 34] {
        for chunk in [INDEXED_AUTHORITY.len(), 1] {
            let mut update = Vec::new();
            assert!(
                PrefixedInt::<5>::new(capacity)
                    .try_encode(0x20, &mut update)
                    .is_ok()
            );
            let mut conn = Session::<Plan>::try_connect().expect("connection");
            let first = Frame::new(1, &update)
                .try_headers(Boundary::End, Block::More)
                .expect("HEADERS");
            let _ = conn
                .ingress()
                .ingest(&first)
                .expect("header storage and table limit");
            assert!(conn.next_event().is_none());
            let chain = if chunk == INDEXED_AUTHORITY.len() {
                Block::End
            } else {
                Block::More
            };
            let part = Frame::new(1, &INDEXED_AUTHORITY[..chunk])
                .try_continue(chain)
                .expect("CONTINUATION");
            let owner = Shared::try_copy(&part).expect("input owner");
            let result = Tracker::fail_after(0, || conn.ingress().ingest(owner));
            assert!(matches!(
                result,
                Err(Error::Hpack(decode::Error::Allocation(
                    alloc::Error::Exhausted
                )))
            ));
        }
    }
}

#[test]
fn rejects_missing_name() {
    for chunk in [MISSING_INDEXED_NAME.len(), 1] {
        let mut conn = Session::<Plan>::try_connect().expect("connection");
        let first = Frame::new(1, &[])
            .try_headers(Boundary::End, Block::More)
            .expect("HEADERS");
        let _ = conn.ingress().ingest(&first).expect("header storage");
        let chain = if chunk == MISSING_INDEXED_NAME.len() {
            Block::End
        } else {
            Block::More
        };
        let part = Frame::new(1, &MISSING_INDEXED_NAME[..chunk])
            .try_continue(chain)
            .expect("CONTINUATION");
        let owner = Shared::try_copy(&part).expect("input owner");
        let result = Tracker::fail_after(0, || conn.ingress().ingest(owner));
        assert!(matches!(result, Err(Error::Hpack(decode::Error::BadIndex))));
    }
}
