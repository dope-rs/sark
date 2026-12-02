use data::raw::Payload as _;
use dope_net::link::egress::data;
use o3::buffer::raw::Scatter as _;
use sark_core::manifold::Content;
use sark_http::payload::compress::{Compression as _, Gzip, Output};

#[test]
fn compressed_owner_returns() {
    let mut gzip = Gzip::try_new().expect("gzip allocation");
    let Output::Compressed(owner) = gzip.encode(&[b'x'; 256]) else {
        panic!("compressible frame");
    };
    let pointer = owner.as_ref().as_ptr();
    let len = owner.len();
    let value: Content<'_> = Content::Frozen(owner);
    assert_eq!(value.len(), len);
    assert_eq!(value.charge().resident_bytes, Gzip::CAPACITY.get());
    assert_eq!(value.charge().owners, 1);
    drop(gzip);
    let mut position = Default::default();
    // SAFETY: the compressed output owns a complete nonempty gzip frame.
    let mut chunks = unsafe { value.resume(&mut position, data::Offset::ZERO) };
    let mut view = chunks.take_bytes(len);
    let first = view.next().expect("nonempty compressed frame");
    assert_eq!(first.bytes().as_ptr(), pointer);
    assert_eq!(first.bytes().len(), len);
    assert!(first.bytes().starts_with(&[0x1f, 0x8b]));
    assert!(view.next().is_none());
}
