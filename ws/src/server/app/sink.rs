use std::ops;

use crate::server;

pub trait Sink {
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

    /// Maximum encoded application bytes for this complete message.
    fn capacity(&self, payload: usize) -> Result<usize, server::Error>;

    fn message(
        &self,
        msg: server::Message<'_>,
        out: &mut server::Response<'_>,
    ) -> Result<ops::ControlFlow<()>, server::Error>;

    fn failed(&self, error: server::Error);
}
