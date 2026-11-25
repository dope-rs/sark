use sark_core::body::credit;

use crate::server::payload;

/// Body credit returned when head admission rejects a selected route.
pub(crate) enum Rejected<O: credit::Origin = credit::raw::Stored> {
    Body(credit::Release<O>),
    /// A duplex selection whose retained storage was released at rejection and
    /// which never held request-body credit.
    Duplex,
}

impl<O: credit::Origin> Rejected<O> {
    pub(crate) fn discard<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: E,
    ) -> Result<(), payload::Error> {
        match self {
            Self::Body(body) => payload::discard(body, ledger, evidence),
            Self::Duplex => Ok(()),
        }
    }
}
