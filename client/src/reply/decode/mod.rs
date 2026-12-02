use dope::core::driver::schedule::clock::Check;
use o3::{
    base::cell::region,
    buffer::{
        resident,
        segments,
        storage,
    },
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

mod raw {
    use super::*;
    use o3::buffer::raw::Chunks as _;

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
                let body = &response;
                let expected = body
                    .suffix::<4>()
                    .map_or(0, |footer| u32::from_le_bytes(footer) as usize);
                let plan = gunzip.try_plan(body.chunks(), expected, checks);
                let plan = match plan {
                    Ok(plan) => plan,
                    Err(Checked::Work(error)) => {
                        break 'decode Err(Checked::Work(inflate::DecodeError::Stream(error)));
                    }
                    Err(Checked::Check(error)) => break 'decode Err(Checked::Check(error)),
                };
                let output = gunzip.decode_owned(plan, self.limit, &self.budget, checks);
                output.map(storage::Shared::<resident::State<'d>>::from)
            };
            match decoded {
                Ok(body) => {
                    // SAFETY: the read loan ended; this response solely owns its original key.
                    unsafe { response.key.clear(response.root) };
                    response.key = segments::raw::Key::EMPTY;
                    if let Ok(owner) = storage::NonEmpty::try_new(body) {
                        // SAFETY: the empty key belongs to the same original root.
                        unsafe { response.key.try_insert(response.root, owner) }.map_err(
                            |rejected| {
                                Checked::Work(crate::Error::Capacity(
                                    crate::capacity::Error::ResponseSegments(rejected.discard()),
                                ))
                            },
                        )?;
                    }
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
}
