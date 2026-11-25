mod plan;

use dope::manifold::network::connection::egress::{NonEmpty, pair};
use o3::{
    buffer::pool,
    mem::{self, Return},
};
pub use plan::Plan;
use sark_core::{life::session, manifold::client::io};

use crate::{
    ClientRole,
    conn::{machine::ops::state, outputs::transfer},
};

/// Linear H2 final-link admission.
#[must_use = "dropping a prepared write keeps H2 egress unchanged"]
pub struct Prepared<'a, C: session::Storage + 'a> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Pooled<'a, C>,
}

impl<'a, C: session::Storage + 'a> Prepared<'a, C> {
    pub(crate) fn new(
        state: &'a mut state::State<ClientRole>,
        write: transfer::Pooled<'a, C>,
    ) -> Self {
        Self { state, write }
    }

    pub fn try_bind(self) -> Result<io::Offer<Prefix<'a, C>, Body<'a, C>>, io::Failure> {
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

pub struct Prefix<'a, C: session::Storage> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Prefix<'a, C>,
}

pub struct Body<'a, C: session::Storage> {
    state: &'a mut state::State<ClientRole>,
    write: transfer::Body<'a, C>,
}

impl<C: session::Storage> Return for Prefix<'_, C> {
    type Item = NonEmpty<pool::Cursor>;

    fn return_item(self, value: Self::Item) {
        self.write.return_item(value);
    }
}

impl<C: session::Storage> Return for Body<'_, C> {
    type Item = NonEmpty<pair::Source<C>>;

    fn return_item(self, value: Self::Item) {
        self.write.return_item(value);
    }
}

impl<C: session::Storage> Prefix<'_, C> {
    pub fn commit(self) {
        let write = self.write.commit();
        self.state.commit_write(write);
    }
}

impl<C: session::Storage> Body<'_, C> {
    pub fn commit(self) {
        let write = self.write.commit();
        self.state.commit_write(write);
    }
}
