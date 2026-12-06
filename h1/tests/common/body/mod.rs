use o3::mem::slot;
use sark_core::body::{
    admit::{Length, Plan},
    flow, ingress,
};
use sark_h1::{View, wire};
use sark_http::h1::chunk::Limit;
use std::mem::MaybeUninit;

pub mod chunks;

pub fn streamed<'s, 'd, C: flow::raw::Buffer<'d>>(
    storage: &'s mut MaybeUninit<C::Ingress>,
    ranges: &mut ingress::Ranges,
) -> (slot::Occupied<'s, C::Ingress>, usize) {
    let len = ingress::MAX_CHUNK_PAYLOAD_RANGES + ingress::PAGE_BYTES;
    let mut wire = b"1\r\na\r\n".repeat(ingress::MAX_CHUNK_PAYLOAD_RANGES);
    wire.extend_from_slice(format!("{:x}\r\n", ingress::PAGE_BYTES).as_bytes());
    wire.extend_from_slice(&[b'a'; ingress::PAGE_BYTES]);
    wire.extend_from_slice(b"\r\n0\r\n\r\n");
    // SAFETY: storage and ranges belong to this request until the completed pages are returned.
    let parsed = unsafe {
        wire::raw::Chunked::default().decode::<C>(
            View::Borrowed(&wire),
            0,
            &Limit::with_body(len),
            &mut Default::default(),
            storage,
            ranges,
        )
    }
    .expect("valid chunked body");
    // SAFETY: a successful decode initialized the original slot.
    let mut pages = unsafe { slot::raw::Vacant::new(storage).assume_init() };
    let (used, flow) = parsed.expect("complete body");
    assert_eq!(used, wire.len());
    assert!(matches!(flow, wire::raw::Flow::Streamed));
    // SAFETY: the parser completed this exact pair of pages and ranges.
    unsafe { flow::raw::Ingress::<'d, C>::flush(pages.get_mut(), ranges) }.expect("flush body");
    let retained = flow::raw::Ingress::<'d, C>::retained_len(&*pages);
    let track = Plan::new(C::INTAKE.retention(), len, Length::Unknown)
        .try_admit(len, retained)
        .expect("admitted chunked body");
    assert_eq!(track.len(), len);
    (pages, len)
}
