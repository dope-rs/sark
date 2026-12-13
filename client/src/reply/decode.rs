use dope::core::driver::schedule::clock::Check;
use o3::{
    base::cell::region,
    buffer::{self, resident, storage},
};
use sark_core::http::{
    h1::head::response::Coding,
    payload::compress::inflate::{self, Checked},
};

use crate::reply::Scoped;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Policy {
    #[default]
    Strict,
    Lenient,
}

const _: () = assert!(size_of::<Policy>() == 1);

/// Reusable response content decoder bound to one resident domain.
pub struct Decoder<'d> {
    gunzip: region::Value<region::Identity<'d>, inflate::Gzip>,
    budget: resident::Budget<'d>,
    limit: usize,
    policy: Policy,
}

impl<'d> Decoder<'d> {
    pub fn new(
        policy: Policy,
        limit: usize,
        budget: resident::Budget<'d>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Self {
        Self {
            gunzip: token.bind(inflate::Gzip::default()),
            budget,
            limit,
            policy,
        }
    }

    pub fn decode<'a, const N: usize, E: Copy>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        mut response: Scoped<'a, 'd>,
        checks: &[Check<'_, E>; N],
    ) -> Result<Scoped<'a, 'd>, Checked<crate::Error, E>> {
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        let coding = response.coding;
        if coding != Some(Coding::Gzip) {
            return Ok(response);
        }
        let gunzip = token.borrow_mut(&self.gunzip);
        let hint = buffer::raw::Chunks::suffix::<4>(&response)
            .map_or(0, |footer| u32::from_le_bytes(footer) as usize);
        let decoded = match gunzip.try_plan(buffer::raw::Chunks::chunks(&response), hint, checks) {
            Ok(plan) => gunzip.decode_owned(plan, self.limit, &self.budget, checks),
            Err(Checked::Work(error)) => Err(Checked::Work(inflate::DecodeError::Stream(error))),
            Err(Checked::Check(error)) => return Err(Checked::Check(error)),
        };
        response.coding = match decoded {
            Ok(output) => {
                let owner = storage::NonEmpty::try_new(storage::Shared::from(output)).ok();
                response
                    .body
                    .try_replace(owner)
                    .map_err(|rejected| Checked::Work(crate::reply::segment_error(rejected)))?;
                None
            }
            Err(Checked::Work(_)) if self.policy == Policy::Lenient => coding,
            Err(Checked::Work(error)) => {
                return Err(Checked::Work(crate::Error::Decompression(error)));
            }
            Err(Checked::Check(error)) => return Err(Checked::Check(error)),
        };
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        Ok(response)
    }
}
