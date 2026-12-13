use crate::body::credit::{Amount, Family, Ledger, Stored};
use core::marker::PhantomData;
use o3::{
    base::{cell::region, marker::ThreadBound},
    buffer::segments,
};

pub struct Account<'d, F: Family = ()> {
    retained: Amount,
    rows: F::Rows<Stored<'d>>,
    _thread: ThreadBound,
}

impl<F: Family> Account<'_, F> {
    pub fn try_new<E>(
        build: impl for<'id> FnOnce(Stored<'id>) -> Result<F::Rows<Stored<'id>>, E>,
    ) -> Result<Self, E> {
        Ok(Self {
            retained: Amount::default(),
            rows: build(Stored(PhantomData))?,
            _thread: ThreadBound::NEW,
        })
    }

    pub fn enter<R>(
        &mut self,
        run: impl for<'id, 'a> FnOnce(&'a mut F::Rows<Stored<'id>>, Ledger<'a, Stored<'id>>) -> R,
    ) -> R {
        run(
            &mut self.rows,
            Ledger::new(&mut self.retained, Stored(PhantomData)),
        )
    }

    pub fn inspect<R>(&self, read: impl for<'id> FnOnce(&F::Rows<Stored<'id>>) -> R) -> R {
        read(&self.rows)
    }

    pub const fn retained(&self) -> Amount {
        self.retained
    }
}

impl Account<'_> {
    pub const fn new() -> Self {
        Self {
            retained: Amount::new(0, segments::Count::EMPTY),
            rows: (),
            _thread: ThreadBound::NEW,
        }
    }

    pub fn scope<R>(
        &mut self,
        run: impl for<'id> FnOnce(Ledger<'_, region::Identity<'id>>) -> R,
    ) -> R {
        region::Seed::scope(&mut self.retained, |seed, retained| {
            run(Ledger::new(retained, seed.token().proof()))
        })
    }
}

impl Default for Account<'_> {
    fn default() -> Self {
        Self::new()
    }
}
