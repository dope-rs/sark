use o3::mem::slot;
use sark_core::body::{
    admit::{Length, Plan},
    flow, ingress,
};
use sark_h1::{
    View,
    wire::{self, body::Decode, read},
};
use sark_http::h1::chunk::Limit;
use std::mem::MaybeUninit;

pub const FRAMING: &[(&[u8], &[u8])] = &[
    (b"a", b"1\r\n"),
    (b"123456789abcdef", b"f\r\n"),
    (b"123456789abcdef0", b"10\r\n"),
    (b"same body through every retry", b"1d\r\n"),
];

pub struct Body(Vec<u8>);

impl Body {
    pub fn chunked() -> Self {
        let mut wire = b"1\r\na\r\n".repeat(ingress::MAX_CHUNK_PAYLOAD_RANGES);
        wire.extend_from_slice(format!("{:x}\r\n", ingress::PAGE_BYTES).as_bytes());
        wire.extend_from_slice(&[b'a'; ingress::PAGE_BYTES]);
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        Self(wire)
    }

    pub fn pages<'s, 'd, C: flow::Buffer<'d>>(
        &self,
        storage: &'s mut MaybeUninit<C::Ingress>,
    ) -> Result<(flow::Flushed<'s, C::Ingress>, usize), wire::Failure> {
        let len = ingress::MAX_CHUNK_PAYLOAD_RANGES + ingress::PAGE_BYTES;
        let mut ranges = ingress::Ranges::default();
        let (parsed, pages) = read::Chunked::default().decode::<C, _>(
            View::Borrowed(&self.0),
            0,
            &Limit::with_body(len),
            &mut Default::default(),
            slot::Vacant::new(storage),
            &mut ranges,
        )?;
        if !matches!(parsed, Some((used, read::Flow::Streamed)) if used == self.0.len()) {
            return Err(Decode::Framing.into());
        }
        let pages =
            flow::Flushed::try_new::<C>(pages, &mut ranges).map_err(wire::Failure::Ingress)?;
        let retained = flow::Ingress::<'d, C>::retained_len(&*pages);
        let track = Plan::new(C::INTAKE.retention(), len, Length::Known(len))
            .try_admit(len, retained)
            .map_err(wire::Failure::Admission)?;
        Ok((pages, track.len()))
    }
}
