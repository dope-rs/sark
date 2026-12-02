use std::marker;

use dope::core::random;
use sark_core::life::session;
use sark_http::{field::metadata::section::rules, payload::compress::dynamic::hash};

use crate::{
    ClientRole,
    conn::{self, config, machine},
};

/// Validated storage and connection plan for one H2 client.
pub struct Plan<F = rules::RetainRaw> {
    config: config::Validated<ClientRole>,
    marker: marker::PhantomData<fn() -> F>,
}

impl<F> Copy for Plan<F> {}

impl<F> Clone for Plan<F> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<F> Plan<F> {
    pub fn new(slots: usize) -> Result<Self, config::Error> {
        let raw = config::Config {
            stream_capacity: slots,
            ..config::Config::default()
        };
        Ok(Self::from(config::Validated::new(raw)?))
    }

    /// Exact byte capacity admitted for this connection's input queue.
    #[doc(hidden)]
    pub const fn inbound_capacity(&self) -> usize {
        self.config.inbound_capacity()
    }
}

impl<F> From<config::Validated<ClientRole>> for Plan<F> {
    /// Retains an already validated connection configuration without checking it again.
    fn from(config: config::Validated<ClientRole>) -> Self {
        Self {
            config,
            marker: marker::PhantomData,
        }
    }
}

impl<F: rules::Policy> Plan<F> {
    pub fn open<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    >(
        self,
    ) -> Result<machine::Connection<'d, ClientRole, F, C>, conn::Build> {
        machine::Connection::from_plan(self.config)
    }

    pub fn open_seeded<
        'd,
        C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    >(
        self,
        seed: &random::Seed,
    ) -> Result<machine::Connection<'d, ClientRole, F, C>, conn::Build> {
        machine::Connection::from_seed(self.config, hash::Seed::new(seed))
    }
}

const _: () = assert!(!core::mem::needs_drop::<Plan>());
const _: () =
    assert!(core::mem::size_of::<Plan>() == core::mem::size_of::<config::Validated<ClientRole>>());
