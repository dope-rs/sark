use data::raw::Payload as _;
use dope_net::link::egress::data;
use o3::{
    buffer::{
        hold::Charge,
        raw::Scatter as _,
        storage,
        write::{Commit, Sink as _, SpareExt as _},
    },
    mem::raw::Convert,
};
use sark_core::manifold::Content;
use sark_http::payload::compress::{Compression as _, Gzip};

#[test]
fn retains_allocated_bytes() {
    let mut bytes = storage::Owned::try_with(32).expect("body allocation");
    let mut spare = bytes.spare();
    spare.write_slice(b"ab").expect("initialized prefix");
    Commit::commit(spare);
    let capacity = bytes.capacity();
    let value: Content<'_> = Convert::into(storage::NonEmpty::try_new(bytes).expect("body bytes"));
    let extent = value.extent::<true>();
    assert_eq!((extent.bytes().get(), extent.resident().get()), (2, capacity));
    assert_eq!(
        value.measure::<true>(),
        (2, Charge::from_commit(2, capacity, 1))
    );
}

#[test]
fn compressed_owner_returns() {
    let mut gzip = Gzip::try_new().expect("gzip allocation");
    let owner = gzip.encode(&[b'x'; 256]).expect("compressible frame");
    let pointer = owner.as_ref().as_ptr();
    let len = owner.len();
    let value: Content<'_> = Content::Frozen(owner);
    assert_eq!(value.len(), len);
    assert_eq!(
        value.measure::<false>(),
        (0, Charge::from_commit(len, Gzip::CAPACITY.get(), 1))
    );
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
