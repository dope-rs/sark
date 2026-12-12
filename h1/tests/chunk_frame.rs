pub mod common;

use common::body::chunks;
use dope::{
    core::io::transfer,
    net::link::egress::data::{self, Offset},
};
use dope_test::alloc::Tracker;
use o3::buffer::{self, Residency, hold, resident, storage};
use sark_h1::session::output::Frame;
use sark_http::payload::response::dispatch::chunk::Chunk;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn collect(frame: &Frame<'_>, offset: Offset, cap: usize) -> Vec<u8> {
    use buffer::raw::Scatter as _;
    use data::raw::Payload as _;

    assert!(offset.get() < frame.len());
    // SAFETY: the fixture offset is inside this unchanged frame.
    let mut chunks = unsafe { frame.resume(&mut (), offset) };
    let mut wire = Vec::with_capacity(chunks.remaining());
    while let Some(chunk) = chunks.take_bytes(cap).next() {
        wire.extend_from_slice(chunk.bytes());
    }
    wire
}

#[test]
fn scatter_matches_wire() {
    use data::raw::Payload as _;
    for &(body, expected) in chunks::FRAMING {
        let owner = storage::Shared::try_copy(body);
        let owner = owner.expect("test chunk allocation succeeds");
        let body = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner));
        let body = body.expect("chunk fixture must be non-empty");
        let frame = Frame::chunk(body);
        assert_eq!(frame.len(), expected.len());
        for cap in [1, 7] {
            assert_eq!(collect(&frame, Offset::ZERO, cap), expected);
        }
    }
}

#[test]
fn offsets_match_suffix() {
    let owner = storage::Shared::try_copy(b"123456789abcdef0");
    let owner = owner.expect("test chunk allocation succeeds");
    let body = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner));
    let body = body.expect("chunk fixture must be non-empty");
    let frame = Frame::chunk(body);
    let expected = b"10\r\n123456789abcdef0\r\n";
    for start in 0..expected.len() {
        let len = transfer::Len::try_new(start).expect("fixture fits transfer domain");
        assert_eq!(collect(&frame, Offset::from_len(len), 3), expected[start..]);
    }
}

#[test]
fn retains_chunk_owner() {
    use buffer::raw::Scatter as _;
    use data::raw::Payload as _;
    let source = b"same body through every retry";
    let owner = storage::Shared::try_copy(source).expect("chunk owner");
    let resident = owner.resident();
    let pointer = owner.as_ref().as_ptr();
    let chunk = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner))
        .expect("non-empty chunk");
    let ((body, end), allocs) = Tracker::count(|| (Frame::chunk(chunk), Frame::terminator()));
    assert_eq!(allocs, 0);
    assert_eq!(
        body.measure::<false>().1,
        hold::Charge::from_commit(source.len() + 6, resident + size_of::<usize>() * 2 + 4, 3),
    );
    assert_eq!(end.measure::<false>().1, hold::Charge::from_commit(5, 5, 1));
    // SAFETY: the closed Frame constructor retains this nonempty chunk.
    let mut cursor = unsafe { body.resume(&mut (), Offset::ZERO) };
    let bytes = cursor.take_bytes(usize::MAX).nth(1).expect("chunk payload");
    assert_eq!(bytes.bytes().as_ptr(), pointer);
    assert_eq!(collect(&end, Offset::ZERO, 2), b"0\r\n\r\n");
}
