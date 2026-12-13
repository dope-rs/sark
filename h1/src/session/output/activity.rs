use core::convert::Infallible;
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use dope_fiber::task::storage::fixed::Id;
use o3::depot::arena::slab;
use sark_core::life::{self, exchange, sequence};

pub trait Activity<K = Infallible>: Default + super::Sealed {
    type Key;

    fn key(&self) -> Option<&Self::Key>;
    fn park(&mut self, key: K);

    fn is_active(&self) -> bool {
        self.key().is_some()
    }

    fn cancel<'d, const STAGED: bool, const Q: usize, ID, Flat, L>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, ID>,
        quota: [&mut u32; Q],
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        L: sequence::Mode<conn::Id<'d, ID>>,
    {
        const {
            assert!(Q <= 1);
        }
        member.discard();
        super::reset(self, quota);
        if let Some(exchange) = exchange {
            if STAGED {
                super::ready::<_, _, false, 0>(life, exchange);
            } else {
                life.observe(life::Event::TaskCancelled(exchange));
            }
            exchange.retire(life, life::Outcome::Cancelled);
        }
    }
}

impl Activity for () {
    type Key = Infallible;

    fn key(&self) -> Option<&Self::Key> {
        None
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<I> Activity for Option<I> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        self.as_ref()
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<'s, 'd, D> Activity<Id<'s, 'd, D>> for Option<Id<'s, 'd, D>> {
    type Key = Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        self.as_ref()
    }

    fn park(&mut self, key: Self::Key) {
        *self = Some(key);
    }
}
