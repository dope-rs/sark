use dope_net::link::egress::data::{Content, Offset, Payload as _};
use o3::buffer::{hold::Charge, raw::Scatter as _};
use sark_core::http::payload::compress::{Compression as _, Gzip};
use std::convert::Infallible;

#[test]
fn compressed_owner_returns() {
    let mut gzip = Gzip::try_new().expect("gzip allocation");
    let owner = gzip.encode(&[b'x'; 256]).expect("compressible frame");
    let pointer = owner.as_ref().as_ptr();
    let len = owner.len();
    let value = Content::<Infallible, _>::Frozen(owner.into_span());
    assert_eq!(value.len(), len);
    assert_eq!(
        value.measure::<false>(),
        (0, Charge::from_commit(len, Gzip::CAPACITY.get(), 1))
    );
    drop(gzip);
    let mut chunks = value.resume(Offset::ZERO).expect("retained frame");
    let mut view = chunks.take_bytes(len);
    let bytes = view.next().expect("nonempty compressed frame").bytes();
    assert_eq!((bytes.as_ptr(), bytes.len()), (pointer, len));
    assert!(bytes.starts_with(&[0x1f, 0x8b]));
    assert!(view.next().is_none());
}
