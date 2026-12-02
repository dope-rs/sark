pub mod common;

use std::num::NonZero;

use common::body::chunks;
use dope::net::link::egress::data::raw::Payload as _;
use dope_test::alloc::Tracker;
use o3::buffer::{
    raw::Scatter as _,
    resident,
    storage,
};
use sark_h1::server::payload::Frame;
use sark_http::payload::response::dispatch::chunk::Chunk;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scatter_matches_wire() {
    for &(body, expected) in chunks::FRAMING {
        let owner = storage::Shared::try_copy(body);
        let owner = owner.expect("test chunk allocation succeeds");
        let body = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner));
        let body = body.expect("chunk fixture must be non-empty");
        let frame = Frame::chunk(body);
        assert_eq!(frame.len(), expected.len());
        assert_eq!(
            chunks::collect(&frame, NonZero::<usize>::MIN),
            expected
        );
        assert_eq!(
            chunks::collect(&frame, NonZero::new(7).expect("non-zero cap")),
            expected
        );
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
    let cap = NonZero::<usize>::new(3);
    let cap = cap.expect("non-zero traversal cap");

    for offset in 0..expected.len() {
        // SAFETY: this loop admits offsets strictly below the exact frame length.
        let mut chunks = unsafe {
            frame.resume(&mut (), chunks::try_position(offset).expect("offset fits transfer domain"))
        };
        let mut wire = Vec::with_capacity(expected.len() - offset);
        while let Some(chunk) = chunks.take_bytes(cap.get()).next() {
            wire.extend_from_slice(chunk.bytes());
        }
        assert_eq!(wire, expected[offset..]);
    }
}

#[test]
fn frames_retain_owners_without_allocation() {
    let owner = storage::Shared::try_copy(b"same body through every retry").expect("chunk owner");
    let pointer = owner.as_ref().as_ptr();
    let chunk = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner)).expect("non-empty chunk");
    let ((body, end), allocations) = Tracker::count(|| {
        (Frame::chunk(chunk), Frame::terminator())
    });
    assert_eq!(allocations, 0);
    // SAFETY: the closed Frame constructor retains this nonempty chunk.
    let mut cursor = unsafe { body.resume(&mut (), dope::net::link::egress::data::Offset::ZERO) };
    let bytes = cursor.take_bytes(usize::MAX).nth(1).expect("chunk payload");
    assert_eq!(bytes.bytes().as_ptr(), pointer);
    assert_eq!(
        chunks::collect(&end, NonZero::new(2).expect("non-zero cap")),
        b"0\r\n\r\n"
    );
}
