pub mod common;

use common::body::FRAMING;
use dope::net::link::egress::data::{Offset, Payload};
use dope_test::alloc::Tracker;
use o3::buffer::{Residency, hold::Charge, raw::Scatter as _, resident, storage};
use sark_h1::session::output::Encode;
use sark_http::payload::response::dispatch::chunk::Chunk;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scatter_matches_wire() {
    for &(body, prefix) in FRAMING {
        let owner = storage::Shared::try_copy(body).expect("chunk owner");
        let resident = owner.resident();
        let pointer = owner.as_ref().as_ptr();
        let chunk = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(owner))
            .expect("non-empty chunk");
        let sample = Tracker::begin();
        let frame = chunk.frame();
        assert_eq!(sample.finish().allocations, 0);
        let len = prefix.len() + body.len() + 2;
        assert_eq!(frame.len(), len);
        assert_eq!(
            frame.measure::<false>().1,
            Charge::from_commit(len, resident + size_of::<usize>() * 2 + 4, 3),
        );
        let mut cursor = frame.resume(Offset::ZERO).expect("nonempty frame");
        let mut parts = cursor.take_bytes(usize::MAX);
        assert_eq!(parts.next().expect("prefix").bytes(), prefix);
        let data = parts.next().expect("payload").bytes();
        assert_eq!(data.as_ptr(), pointer);
        assert_eq!(data, body);
        assert_eq!(parts.next().expect("suffix").bytes(), b"\r\n");
        assert!(parts.next().is_none());
    }

    let sample = Tracker::begin();
    let end = Chunk::terminator();
    assert_eq!(sample.finish().allocations, 0);
    assert_eq!(end.measure::<false>().1, Charge::from_commit(5, 5, 1));
    let mut cursor = end.resume(Offset::ZERO).expect("terminator");
    assert!(
        cursor
            .take_bytes(usize::MAX)
            .flat_map(|part| part.bytes())
            .eq(b"0\r\n\r\n")
    );
}
