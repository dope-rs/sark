use std::{convert::Infallible, marker::PhantomData, mem::size_of};

use o3::base::cell::region;
use o3::buffer::segments;

use crate::body::Seal;

mod account;
mod ledger;
mod loan;
mod single;
pub use account::Account;
pub use ledger::Ledger;
pub use loan::Loan;
pub use single::Single;

#[derive(Clone, Copy, Debug)]
pub struct Stored<'id, C = Amount>(PhantomData<(region::Identity<'id>, C)>);

pub trait Family {
    type Rows<O: Origin>;
}

impl Family for () {
    type Rows<O: Origin> = ();
}

/// An unforgeable zero-sized account identity or its private persisted form.
pub trait Origin: Domain<Total = Amount> {}

pub trait Domain: Seal + Copy {
    type Total: Balance;
}

impl<C: Balance> Domain for Stored<'_, C> {
    type Total = C;
}

impl Domain for region::Identity<'_> {
    type Total = Amount;
}

impl Origin for Stored<'_> {}
impl Origin for region::Identity<'_> {}

pub trait Parts: Seal + Copy {
    fn parts(&self) -> &segments::Count;
}

impl Parts for () {
    fn parts(&self) -> &segments::Count {
        &segments::Count::EMPTY
    }
}

impl Parts for segments::Count {
    fn parts(&self) -> &segments::Count {
        self
    }
}

impl Parts for Amount {
    fn parts(&self) -> &segments::Count {
        &self.chunks
    }
}

pub trait Balance: Parts + Default + Into<Amount> {
    type Ceiling: Copy;
    type Prepared<'a, C: Balance + 'a>: Into<Amount>
    where
        Self: 'a;

    fn reserve<'a, C: Balance>(
        &'a mut self,
        conn: &'a mut C,
        amount: Amount,
        request: Limits,
        total: C::Ceiling,
    ) -> Result<Self::Prepared<'a, C>, Error>;
    fn retire<C: Balance>(&mut self, conn: &mut C, amount: Amount) -> Amount;
    fn try_charge(
        self,
        amount: Amount,
        after: Amount,
        request: Limits,
        total: Self::Ceiling,
    ) -> Result<Self, Error>;
    fn debit(&mut self, amount: Amount) -> Amount;
    fn try_debit(&mut self, amount: Amount) -> Result<(), Error>;
}

impl Balance for () {
    type Ceiling = ();
    type Prepared<'a, C: Balance + 'a> = ();

    fn reserve<'a, C: Balance>(
        &'a mut self,
        _: &'a mut C,
        _: Amount,
        _: Limits,
        _: C::Ceiling,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn retire<C: Balance>(&mut self, _: &mut C, _: Amount) -> Amount {
        Amount::default()
    }
    fn try_charge(self, _: Amount, after: Amount, request: Limits, _: ()) -> Result<Self, Error> {
        after.try_fit(request, Scope::Request)?;
        Ok(())
    }
    fn debit(&mut self, _: Amount) -> Amount {
        Amount::default()
    }
    fn try_debit(&mut self, _: Amount) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Amount {
    bytes: usize,
    chunks: segments::Count,
}

impl Amount {
    pub const fn new(bytes: usize, chunks: segments::Count) -> Self {
        Self { bytes, chunks }
    }

    pub const fn bytes(self) -> usize {
        self.bytes
    }

    pub const fn chunks(self) -> segments::Count {
        self.chunks
    }

    pub const fn is_empty(self) -> bool {
        self.bytes == 0 && self.chunks.is_empty()
    }

    pub fn reserved<E: Evidence + ?Sized>(self, event: &mut E) {
        if self.is_empty() {
            return;
        }
        Mutation::Reserved(self).record(event);
    }

    pub fn released<E: Evidence + ?Sized>(self, event: &mut E, kind: Disposition) {
        if self.is_empty() {
            return;
        }
        Mutation::Released {
            credit: self,
            disposition: kind,
        }
        .record(event);
    }

    fn try_add(self, added: Self, scope: Scope) -> Result<Self, Error> {
        let bytes = self
            .bytes
            .checked_add(added.bytes)
            .ok_or(Error::ByteOverflow {
                scope,
                current: self.bytes,
                added: added.bytes,
            })?;
        let chunks = self
            .chunks
            .checked_add(added.chunks)
            .ok_or(Error::ChunkOverflow {
                scope,
                current: self.chunks,
                added: added.chunks,
            })?;
        Ok(Self { bytes, chunks })
    }

    fn try_fit(self, max: Limits, scope: Scope) -> Result<Self, Error> {
        if self.bytes > max.bytes {
            return Err(Error::ByteLimit {
                scope,
                actual: self.bytes,
                limit: max.bytes,
            });
        }
        if u128::from(self.chunks.into_raw()) > max.chunks as u128 {
            return Err(Error::ChunkLimit {
                scope,
                actual: self.chunks,
                limit: max.chunks,
            });
        }
        Ok(self)
    }

    fn try_sub(self, removed: Self, scope: Scope) -> Result<Self, Error> {
        let bytes = self
            .bytes
            .checked_sub(removed.bytes)
            .ok_or(Error::ByteUnderflow {
                scope,
                current: self.bytes,
                removed: removed.bytes,
            })?;
        let chunks = self
            .chunks
            .checked_sub(removed.chunks)
            .ok_or(Error::ChunkUnderflow {
                scope,
                current: self.chunks,
                removed: removed.chunks,
            })?;
        Ok(Self { bytes, chunks })
    }
}

impl Default for Amount {
    fn default() -> Self {
        Self::new(0, segments::Count::EMPTY)
    }
}

impl From<()> for Amount {
    fn from((): ()) -> Self {
        Self::default()
    }
}

impl Balance for Amount {
    type Ceiling = Limits;
    type Prepared<'a, C: Balance + 'a> = Change<'a, C>;

    fn reserve<'a, C: Balance>(
        &'a mut self,
        conn: &'a mut C,
        amount: Amount,
        request: Limits,
        total: C::Ceiling,
    ) -> Result<Change<'a, C>, Error> {
        let after = self.try_add(amount, Scope::Request)?;
        let all = conn.try_charge(amount, after, request, total)?;
        Ok(Change {
            request: self,
            connection: conn,
            next_request: after,
            next_connection: all,
            changed: amount,
        })
    }
    fn retire<C: Balance>(&mut self, conn: &mut C, amount: Amount) -> Amount {
        conn.debit(amount);
        self.debit(amount)
    }
    fn try_charge(
        self,
        amount: Amount,
        after: Amount,
        request: Limits,
        total: Limits,
    ) -> Result<Self, Error> {
        let all = self.try_add(amount, Scope::Connection)?;
        after.try_fit(request, Scope::Request)?;
        all.try_fit(total, Scope::Connection)
    }
    fn debit(&mut self, amount: Amount) -> Amount {
        self.bytes -= amount.bytes;
        self.chunks = segments::Count::new(self.chunks.into_raw() - amount.chunks.into_raw());
        amount
    }
    fn try_debit(&mut self, amount: Amount) -> Result<(), Error> {
        *self = self.try_sub(amount, Scope::Connection)?;
        Ok(())
    }
}

/// Ownership disposition leaving pre-admission accounting.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Discarded,
    Admitted,
}

/// A committed body mutation exposed to lifecycle evidence.
#[derive(PartialEq, Eq)]
pub enum Mutation {
    Head,
    Reserved(Amount),
    Released {
        credit: Amount,
        disposition: Disposition,
    },
    BuildReady,
}

impl Mutation {
    pub fn record<E: Evidence + ?Sized>(self, event: &mut E) {
        if let Ok(change) = E::Change::try_from(self) {
            event.record(change);
        }
    }
}

impl TryFrom<Mutation> for Infallible {
    type Error = ();

    fn try_from(_: Mutation) -> Result<Self, ()> {
        Err(())
    }
}

/// Receives committed body mutations with statically selected evidence.
pub trait Evidence {
    type Change: TryFrom<Mutation>;

    fn record(&mut self, change: Self::Change);
}

impl<E: Evidence + ?Sized> Evidence for &mut E {
    type Change = E::Change;

    fn record(&mut self, change: Self::Change) {
        E::record(self, change);
    }
}

/// Zero-sized evidence for disabled production topologies.
///
#[derive(Clone, Copy, Default)]
pub struct Disabled;

impl Disabled {
    pub const fn new() -> Self {
        Self
    }
}

impl Evidence for Disabled {
    type Change = Infallible;

    /// `Infallible` admits no value: eliminating it is the whole proof, and it
    /// compiles to no instructions.
    fn record(&mut self, change: Infallible) {
        match change {}
    }
}

/// Remaining pre-admission credit detached from its ingress state.
#[must_use = "released credit must be recorded with its final disposition"]
#[derive(Debug)]
pub struct Release<O: Domain> {
    pub(in crate::body) amount: Amount,
    _origin: O,
}

/// Committed connection-credit disposition after a body is consumed.
#[must_use = "a rejected release must be explicitly abandoned"]
pub enum Discard<O: Domain> {
    Applied,
    Rejected { release: Release<O>, error: Error },
}

impl<O: Domain> Release<O> {
    pub(in crate::body) const fn new(amount: Amount, origin: O) -> Self {
        Self {
            amount,
            _origin: origin,
        }
    }

    pub fn try_discard<E: Evidence>(
        self,
        ledger: &mut Ledger<'_, O>,
        mut evidence: E,
    ) -> Discard<O> {
        if let Err(error) = ledger.amount().try_debit(self.amount) {
            return Discard::Rejected {
                release: self,
                error,
            };
        }
        self.amount.released(&mut evidence, Disposition::Discarded);
        Discard::Applied
    }

    /// Abandons rejected credit and returns its original settlement error.
    pub fn try_abandon<E: Evidence>(
        self,
        ledger: &mut Ledger<'_, O>,
        mut evidence: E,
    ) -> Result<(), Error> {
        match self.try_discard(ledger, &mut evidence) {
            Discard::Applied => Ok(()),
            Discard::Rejected { release, error } => {
                release.discard(evidence);
                Err(error)
            }
        }
    }

    /// Records abandonment when the connection ledger can no longer be settled.
    pub fn discard<E: Evidence>(self, mut evidence: E) {
        self.amount.released(&mut evidence, Disposition::Discarded);
    }
}

/// Byte and owner-count ceilings for one credit domain.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub bytes: usize,
    pub chunks: usize,
}

impl Limits {
    pub const fn new(bytes: usize, chunks: usize) -> Self {
        Self { bytes, chunks }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Scope {
    Request,
    Connection,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    ByteOverflow {
        scope: Scope,
        current: usize,
        added: usize,
    },
    ChunkOverflow {
        scope: Scope,
        current: segments::Count,
        added: segments::Count,
    },
    ByteLimit {
        scope: Scope,
        actual: usize,
        limit: usize,
    },
    ChunkLimit {
        scope: Scope,
        actual: segments::Count,
        limit: usize,
    },
    ByteUnderflow {
        scope: Scope,
        current: usize,
        removed: usize,
    },
    ChunkUnderflow {
        scope: Scope,
        current: segments::Count,
        removed: segments::Count,
    },
}

/// A fully validated body-credit mutation with exclusive commit authority.
pub struct Change<'a, C> {
    request: &'a mut Amount,
    connection: &'a mut C,
    next_request: Amount,
    next_connection: C,
    changed: Amount,
}

impl<C> From<Change<'_, C>> for Amount {
    fn from(change: Change<'_, C>) -> Self {
        *change.request = change.next_request;
        *change.connection = change.next_connection;
        change.changed
    }
}

const _: () = {
    assert!(size_of::<Stored<'static>>() == 0);
    assert!(size_of::<Single>() == 0);
    assert!(size_of::<Account<'_>>() == size_of::<Amount>());
    assert!(size_of::<Ledger<'static, region::Identity<'static>>>() == size_of::<&mut Amount>());
    assert!(size_of::<Loan<&'static mut (), region::Identity<'static>>>() == size_of::<&mut ()>());
    assert!(size_of::<Amount>() == 2 * size_of::<usize>());
    assert!(size_of::<Release<Stored<'_>>>() == size_of::<Amount>());
    assert!(size_of::<Release<region::Identity<'static>>>() == size_of::<Amount>());
    assert!(size_of::<Disabled>() == 0);
};
