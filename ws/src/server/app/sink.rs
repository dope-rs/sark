use std::ops;

use crate::server::{self, Budget};

pub trait Sink {
    type Capacity: Budget;

    /// Checks the opening once after output reservation, before committing the response.
    /// The default rejects a present Origin with `Error::Forbidden`.
    /// An error sends HTTP 403 and is reported unchanged through [`Self::failed`].
    fn opening(&self, request: server::Opening<'_>) -> Result<(), server::Error> {
        if request.origin.is_some() {
            Err(server::Error::Forbidden)
        } else {
            Ok(())
        }
    }

    /// The default reserves one same-size data frame for a plan, or zero raw bytes.
    fn capacity(&self, payload: usize) -> Result<Self::Capacity, server::Error> {
        Self::Capacity::for_payload(payload)
    }

    fn message(
        &self,
        msg: server::Message<'_>,
        out: <Self::Capacity as Budget>::Output<'_>,
    ) -> Result<ops::ControlFlow<()>, server::Error>;

    fn failed(&self, error: server::Error);
}
