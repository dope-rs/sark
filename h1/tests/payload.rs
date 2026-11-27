use data::raw::Payload as _;
use dope::net::link::egress::data;
use dope_test::alloc::Tracker;
use o3::buffer::raw::Scatter as _;
use sark_core::manifold::Content;
use sark_http::payload::compress::{Compression as _, Gzip, Output};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn compressed_owner_returns() {
    let result = Gzip::try_new();
    let mut gzip = result.expect("gzip allocation");
    let mut held = Vec::with_capacity(Gzip::SLOTS.get());
    let (_, allocs) = Tracker::count(|| {
        for _ in 0..2 {
            for _ in 0..Gzip::SLOTS.get() {
                let output = gzip.encode(&[b'x'; 256]);
                assert!(matches!(&output, Output::Compressed(_)));
                if let Output::Compressed(owner) = output {
                    let pointer = owner.as_ref().as_ptr();
                    let len = owner.len();
                    let value: Content<'_> = Content::Frozen(owner);
                    assert_eq!(value.len(), len);
                    assert_eq!(value.charge().resident_bytes, Gzip::CAPACITY.get());
                    assert_eq!(value.charge().owners, 1);
                    let mut position = Default::default();
                    // SAFETY: the compressed output owns a complete nonempty gzip frame.
                    let mut chunks = unsafe { value.resume(&mut position, data::Offset::ZERO) };
                    let mut view = chunks.take_bytes(len);
                    let first = view.next();
                    let first = first.expect("nonempty compressed frame has its first segment");
                    assert_eq!(first.bytes().as_ptr(), pointer);
                    assert_eq!(first.bytes().len(), len);
                    assert!(first.bytes().starts_with(&[0x1f, 0x8b]));
                    assert!(view.next().is_none());
                    held.push(value);
                }
            }
            assert!(matches!(gzip.encode(&[b'x'; 256]), Output::Plain));
            held.clear();
        }
    });
    assert_eq!(allocs, 0);

    let output = gzip.encode(&[b'x'; 256]);
    assert!(matches!(&output, Output::Compressed(_)));
    if let Output::Compressed(owner) = output {
        let value: Content<'_> = Content::Frozen(owner);
        drop(gzip);
        let mut position = Default::default();
        // SAFETY: the compressed output owns a complete nonempty gzip frame.
        let mut chunks = unsafe { value.resume(&mut position, data::Offset::ZERO) };
        let first = chunks.take_bytes(value.len()).next();
        let first = first.expect("nonempty compressed frame has its first segment");
        assert!(first.bytes().starts_with(&[0x1f, 0x8b]));
    }
}
