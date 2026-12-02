pub mod chunks;

use sark_core::body::{
    Buffer,
    admit::{Length, Plan},
    ingress::{self, Ingress},
};
use sark_h1::{
    View,
    wire::body::chunked::{Chunked, Flow},
};
use sark_http::h1::chunk::Limit;

pub fn streamed<C: Buffer<'static, Scan = ()>>(
    pages: &mut C::Ingress,
    ranges: &mut ingress::Ranges,
) -> usize {
    let len = ingress::MAX_CHUNK_PAYLOAD_RANGES + ingress::PAGE_BYTES;
    let mut wire = b"1\r\na\r\n".repeat(ingress::MAX_CHUNK_PAYLOAD_RANGES);
    wire.extend_from_slice(format!("{:x}\r\n", ingress::PAGE_BYTES).as_bytes());
    wire.extend_from_slice(&[b'a'; ingress::PAGE_BYTES]);
    wire.extend_from_slice(b"\r\n0\r\n\r\n");
    let mut parser = Chunked::default();
    // SAFETY: the caller keeps pages and ranges in the same exclusive request root.
    let (used, flow) = unsafe {
        parser.decode::<C>(
            View::Borrowed(&wire),
            0,
            len,
            &Limit::with_body(len),
            &mut (),
            pages,
            ranges,
        )
    }
    .expect("valid chunked wire")
    .expect("the first input contains the complete body");
    assert_eq!(used, wire.len());
    assert!(matches!(flow, Flow::Streamed));
    // SAFETY: these are the unchanged original fields consumed by decode above.
    unsafe { Ingress::<'static, C>::flush(pages, ranges) }.expect("flush completed pages");
    Plan::new(C::INTAKE.retention(), len, Length::Unknown)
        .try_admit(
            len,
            <C::Ingress as Ingress<'static, C>>::retained_len(pages),
        )
        .expect("actual retained length is admitted")
        .len()
}
