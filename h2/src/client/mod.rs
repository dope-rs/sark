mod plan;

use dope::manifold::network::connection::egress::{NonEmpty, pair};
use o3::{
    buffer::{pool, segments},
    mem::{self, Return},
};
pub use plan::Plan;
use sark_core::manifold::client::io;

use crate::{
    ClientRole,
    conn::{machine::ops::state, outputs::transfer},
};

/// Linear H2 final-link admission.
#[must_use = "dropping a prepared write keeps H2 egress unchanged"]
pub struct Prepared<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Pooled<'a, 'd>,
}

impl<'a, 'd> Prepared<'a, 'd> {
    pub(crate) fn new(
        state: &'a mut state::State<ClientRole>,
        write: transfer::Pooled<'a, 'd>,
    ) -> Self {
        Self { state, write }
    }

    pub fn try_bind(self) -> Result<io::Offer<Prefix<'a, 'd>, Body<'a, 'd>>, io::Failure> {
        let Self { state, write } = self;
        Ok(match write.try_bind()? {
            transfer::Offer::Prefix { value, owner } => io::Offer::Prefix(mem::Lease::open(
                Prefix {
                    state,
                    write: owner,
                },
                value,
            )),
            transfer::Offer::Body { value, owner } => io::Offer::Body(mem::Lease::open(
                Body {
                    state,
                    write: owner,
                },
                value,
            )),
        })
    }
}

pub struct Prefix<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Prefix<'a, 'd>,
}

pub struct Body<'a, 'd> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Body<'a, 'd>,
}

impl Return for Prefix<'_, '_> {
    type Item = NonEmpty<pool::Cursor>;

    fn return_item(self, value: Self::Item) {
        self.write.return_item(value);
    }
}

impl<'d> Return for Body<'_, 'd> {
    type Item = NonEmpty<pair::Source<segments::raw::Data<'d, (), core::convert::Infallible>>>;

    fn return_item(self, value: Self::Item) {
        self.write.return_item(value);
    }
}

impl Prefix<'_, '_> {
    pub fn commit(self) {
        let write = self.write.commit();
        self.state.commit_write(write);
    }
}

impl Body<'_, '_> {
    pub fn commit(self) {
        let write = self.write.commit();
        self.state.commit_write(write);
    }
}
