use sark_client::{conn, exchange::capacity};

#[derive(Debug, Eq, PartialEq)]
pub enum Error {
    Capacity(capacity::Error),
    Connection(conn::Kind),
}

impl From<&capacity::Error> for Error {
    fn from(cause: &capacity::Error) -> Self {
        Self::Capacity(*cause)
    }
}

impl<E> From<&conn::Error<E>> for Error {
    fn from(cause: &conn::Error<E>) -> Self {
        Self::Connection(cause.kind())
    }
}
