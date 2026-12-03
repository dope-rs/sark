use dope::core::BranchError;
use o3::mem::slot;
use std::mem::MaybeUninit;
pub mod chunks;

use sark_core::body::{
    self,
    admit::{Finished, Length, Plan, Track},
    flow, ingress,
};
use sark_h1::{
    View,
    wire::{self, body::Decode},
};
use sark_http::h1::chunk::Limit;

pub struct Stream {
    wire: Vec<u8>,
    len: usize,
}

impl Stream {
    pub fn new() -> Self {
        let len = ingress::MAX_CHUNK_PAYLOAD_RANGES + ingress::PAGE_BYTES;
        let mut wire = b"1\r\na\r\n".repeat(ingress::MAX_CHUNK_PAYLOAD_RANGES);
        wire.extend_from_slice(format!("{:x}\r\n", ingress::PAGE_BYTES).as_bytes());
        wire.extend_from_slice(&[b'a'; ingress::PAGE_BYTES]);
        wire.extend_from_slice(b"\r\n0\r\n\r\n");
        Self { wire, len }
    }

    pub fn decode<'d, C: flow::raw::Buffer<'d>>(
        self,
        pages: &mut MaybeUninit<C::Ingress>,
        ranges: &mut ingress::Ranges,
    ) -> Result<
        Option<(usize, usize, wire::raw::Flow, Track<Finished>)>,
        BranchError<Decode, body::Error>,
    > {
        let mut parser = wire::raw::Chunked::default();
        // SAFETY: the caller keeps pages and ranges in the same exclusive request root.
        let parsed = unsafe {
            parser.decode::<C>(
                View::Borrowed(&self.wire),
                0,
                self.len,
                &Limit::with_body(self.len),
                &mut Default::default(),
                pages,
                ranges,
            )
        }
        .map_err(BranchError::First)?;
        // SAFETY: successful decode initialized this same backing and relinquished its destructor.
        let mut pages = unsafe { slot::raw::Vacant::new(pages).assume_init() };
        let result = match parsed {
            Some((used, flow)) => {
                // SAFETY: these are the unchanged original fields consumed by decode above.
                unsafe { flow::raw::Ingress::<'d, C>::flush(pages.get_mut(), ranges) }
                    .map_err(Decode::Ingress)
                    .map_err(BranchError::First)?;
                let track = Plan::new(C::INTAKE.retention(), self.len, Length::Unknown)
                    .try_admit(
                        self.len,
                        <C::Ingress as flow::raw::Ingress<'d, C>>::retained_len(pages.get_mut()),
                    )
                    .map_err(BranchError::Second)?;
                Some((used, self.wire.len(), flow, track))
            }
            None => None,
        };
        drop(pages.into_uninit());
        Ok(result)
    }
}
