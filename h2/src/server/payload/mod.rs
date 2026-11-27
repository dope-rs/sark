use sark_core::body::{self, credit};

mod error;
pub use error::Error;

pub(crate) fn discard<O: credit::Origin, E: credit::Evidence>(
    release: credit::Release<O>,
    ledger: &mut credit::raw::Ledger<'_, O>,
    evidence: E,
) -> Result<(), Error> {
    release
        .try_abandon(ledger, evidence)
        .map_err(|error| Error::Body(body::Error::Credit(error)))
}

