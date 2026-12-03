use std::convert::Infallible;

use o3::base::cell::region;
use o3::buffer::segments;

use crate::body::Seal;

pub mod raw;

/// An unforgeable zero-sized account identity or its private persisted form.
pub trait Origin: Seal + Copy {}

impl Origin for raw::Stored {}
impl<'id> Origin for region::Identity<'id> {}

pub trait Balance: Seal + Copy + Default + Into<Amount> {
    type Prepared<'a>: Into<Amount>
    where
        Self: 'a;

    fn reserve<'a>(
        &'a mut self,
        conn: &'a mut Amount,
        amount: Amount,
        request: Limits,
        total: Limits,
    ) -> Result<Self::Prepared<'a>, Error>;
    fn retire(&mut self, conn: &mut Amount, amount: Amount) -> Amount;
    fn parts(&self) -> &segments::Count;
}

impl Balance for () {
    type Prepared<'a> = ();

    fn reserve<'a>(
        &'a mut self,
        _: &'a mut Amount,
        _: Amount,
        _: Limits,
        _: Limits,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn retire(&mut self, _: &mut Amount, _: Amount) -> Amount {
        Amount::default()
    }
    fn parts(&self) -> &segments::Count {
        &segments::Count::EMPTY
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

    pub(in crate::body) fn retire(&mut self, amount: Self) {
        self.bytes -= amount.bytes;
        self.chunks = segments::Count::new(self.chunks.into_raw() - amount.chunks.into_raw());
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
    type Prepared<'a> = Change<'a>;

    fn reserve<'a>(
        &'a mut self,
        conn: &'a mut Amount,
        amount: Amount,
        request: Limits,
        total: Limits,
    ) -> Result<Change<'a>, Error> {
        let after = self.try_add(amount, Scope::Request)?;
        let all = conn.try_add(amount, Scope::Connection)?;
        let after = after.try_fit(request, Scope::Request)?;
        let all = all.try_fit(total, Scope::Connection)?;
        Ok(Change {
            request: self,
            connection: conn,
            next_request: after,
            next_connection: all,
            changed: amount,
        })
    }
    fn retire(&mut self, conn: &mut Amount, amount: Amount) -> Amount {
        Amount::retire(self, amount);
        conn.retire(amount);
        amount
    }
    fn parts(&self) -> &segments::Count {
        &self.chunks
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
pub struct Release<O: Origin = raw::Stored> {
    pub(in crate::body) amount: Amount,
    _origin: O,
}

/// Committed connection-credit disposition after a body is consumed.
#[must_use = "a rejected release must be explicitly abandoned"]
pub enum Discard<O: Origin = raw::Stored> {
    Applied,
    Rejected { release: Release<O>, error: Error },
}

impl<O: Origin> Release<O> {
    pub(in crate::body) const fn new(amount: Amount, origin: O) -> Self {
        Self {
            amount,
            _origin: origin,
        }
    }

    pub fn try_discard<E: Evidence>(
        mut self,
        ledger: &mut raw::Ledger<'_, O>,
        mut evidence: E,
    ) -> Discard<O> {
        let change = match ledger.amount().try_drain(&mut self.amount) {
            Ok(change) => change,
            Err(error) => {
                return Discard::Rejected {
                    release: self,
                    error,
                };
            }
        };
        let freed = Amount::from(change);
        freed.released(&mut evidence, Disposition::Discarded);
        Discard::Applied
    }

    /// Abandons rejected credit and returns its original settlement error.
    pub fn try_abandon<E: Evidence>(
        self,
        ledger: &mut raw::Ledger<'_, O>,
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
pub struct Change<'a> {
    request: &'a mut Amount,
    connection: &'a mut Amount,
    next_request: Amount,
    next_connection: Amount,
    changed: Amount,
}

impl From<Change<'_>> for Amount {
    fn from(change: Change<'_>) -> Self {
        *change.request = change.next_request;
        *change.connection = change.next_connection;
        change.changed
    }
}

impl Amount {
    pub(in crate::body) fn try_release<'a>(
        &'a mut self,
        req: &'a mut Amount,
        amount: Amount,
    ) -> Result<Change<'a>, Error> {
        let next = req.try_sub(amount, Scope::Request)?;
        let total = self.try_sub(amount, Scope::Connection)?;
        Ok(Change {
            request: req,
            connection: self,
            next_request: next,
            next_connection: total,
            changed: amount,
        })
    }

    pub(in crate::body) fn try_drain<'a>(
        &'a mut self,
        req: &'a mut Amount,
    ) -> Result<Change<'a>, Error> {
        let freed = *req;
        self.try_release(req, freed)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Amount>() == 2 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Release>() == core::mem::size_of::<Amount>());
    assert!(
        core::mem::size_of::<Release<region::Identity<'static>>>()
            == core::mem::size_of::<Amount>()
    );
    assert!(core::mem::size_of::<Disabled>() == 0);
};
