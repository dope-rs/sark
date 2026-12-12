use crate::{reply, reply::decode::Decoder};
use dope::{core::driver::storage, manifold::app::creation};
use o3::{base::cell::region, buffer::resident};
use reply::decode::Policy;

const DEFAULT_BODY_LIMIT: usize = 16 * 1024 * 1024;
const DEFAULT_RESIDENT_CAPACITY: usize = 16 * 1024 * 1024;

pub(crate) struct Decode {
    pub(crate) policy: Policy,
    pub(crate) body_limit: usize,
    pub(crate) resident_capacity: usize,
}

impl Decode {
    pub(crate) fn try_build<'d, P, N>(
        self,
        context: &storage::Context<'_, 'd>,
        seed: region::Seed<'d, P, N>,
        domain: &'d mut resident::Domain,
    ) -> Result<Decoder<'d>, creation::Error> {
        let budget = domain
            .try_budget(self.resident_capacity, seed)
            .map_err(creation::Error::Resident)?;
        Ok(Decoder::new(
            self.policy,
            self.body_limit,
            budget.any(),
            context.region(),
        ))
    }
}

impl Default for Decode {
    fn default() -> Self {
        Self {
            policy: Policy::Strict,
            body_limit: DEFAULT_BODY_LIMIT,
            resident_capacity: DEFAULT_RESIDENT_CAPACITY,
        }
    }
}
