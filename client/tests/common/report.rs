use sark_client::{capacity, conn};

#[derive(Debug)]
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
