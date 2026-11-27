use dope::core::driver::schedule::clock::Check;
use o3::{
    base::cell::region,
    buffer::{raw::Chunks as _, resident},
};
use sark_http::{
    h1::head::response::Coding,
    payload::compress::inflate::{self, Checked},
};

use crate::reply::Scoped;

mod policy;

pub use policy::Policy;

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
        if response.coding != Some(Coding::Gzip) {
            return Ok(response);
        }
        let decoded = 'decode: {
            let gunzip = token.borrow_mut(&self.gunzip);
            let body = response.body();
            let expected = body
                .suffix::<4>()
                .map_or(0, |footer| u32::from_le_bytes(footer) as usize);
            let plan = gunzip.try_plan(body.segments(), expected, checks);
            let plan = match plan {
                Ok(plan) => plan,
                Err(Checked::Work(error)) => {
                    break 'decode Err(Checked::Work(inflate::DecodeError::Stream(error)));
                }
                Err(Checked::Check(error)) => break 'decode Err(Checked::Check(error)),
            };
            let output = gunzip.decode_owned(plan, self.limit, &self.budget, checks);
            output.map(|output| output.freeze())
        };
        match decoded {
            Ok(body) => {
                response.body.clear();
                response.body.try_push(body).map_err(|rejected| {
                    Checked::Work(crate::Error::Capacity(
                        crate::capacity::Error::ResponseSegments(rejected.discard()),
                    ))
                })?;
                response.coding = None;
            }
            Err(Checked::Work(error)) if self.policy == Policy::Strict => {
                return Err(Checked::Work(crate::Error::Decompression(error)));
            }
            Err(Checked::Work(_)) => {}
            Err(Checked::Check(error)) => return Err(Checked::Check(error)),
        }
        for check in checks {
            check.check().map_err(Checked::Check)?;
        }
        Ok(response)
    }
}
