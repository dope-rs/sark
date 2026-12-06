use o3::mem::slot;
use sark_core::body::{
    admit::{Length, Plan},
    flow, ingress,
};
use sark_h1::{
    View,
    wire::{self, body::Decode},
};
use sark_http::h1::chunk::Limit;
use std::mem::MaybeUninit;

pub mod chunks;

#[derive(Default)]
pub struct Body {
    decoder: wire::raw::Chunked,
    ranges: ingress::Ranges,
}

impl Body {
    pub fn pages<'s, 'd, C: flow::raw::Buffer<'d>>(
        mut self,
        storage: &'s mut MaybeUninit<C::Ingress>,
    ) -> Result<(slot::Occupied<'s, C::Ingress>, usize), wire::Failure> {
        let len = ingress::MAX_CHUNK_PAYLOAD_RANGES + ingress::PAGE_BYTES;
        let mut wire = b"1\r\na\r\n".repeat(ingress::MAX_CHUNK_PAYLOAD_RANGES);
        wire.extend_from_slice(format!("{:x}\r\n", ingress::PAGE_BYTES).as_bytes());
        wire.extend_from_slice(&[b'a'; ingress::PAGE_BYTES]);
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        // SAFETY: storage and ranges belong to this request until the completed pages are returned.
        let parsed = unsafe {
            self.decoder.decode::<C>(
                View::Borrowed(&wire),
                0,
                &Limit::with_body(len),
                &mut Default::default(),
                storage,
                &mut self.ranges,
            )
        }?;
        // SAFETY: a successful decode initialized the original slot.
        let mut pages = unsafe { slot::raw::Vacant::new(storage).assume_init() };
        if !matches!(parsed, Some((used, wire::raw::Flow::Streamed)) if used == wire.len()) {
            return Err(Decode::Framing.into());
        }
        // SAFETY: the parser completed this exact pair of pages and ranges.
        unsafe { flow::raw::Ingress::<'d, C>::flush(pages.get_mut(), &mut self.ranges) }
            .map_err(wire::Failure::Ingress)?;
        let retained = flow::raw::Ingress::<'d, C>::retained_len(&*pages);
        let track = Plan::new(C::INTAKE.retention(), len, Length::Known(len))
            .try_admit(len, retained)
            .map_err(wire::Failure::Admission)?;
        Ok((pages, track.len()))
    }
}
