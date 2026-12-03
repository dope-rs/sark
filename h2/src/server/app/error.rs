/// Preserves the producing protocol or application failure.
#[derive(Debug)]
pub enum Error<A> {
    Connection(crate::conn::Error),
    Application(A),
}

impl<A> Error<A> {
    pub(in crate::server) fn connection(&self) -> Option<&crate::conn::Error> {
        match self {
            Self::Connection(error) => Some(error),
            Self::Application(_) => None,
        }
    }
}

impl<A> From<crate::conn::Error> for Error<A> {
    fn from(error: crate::conn::Error) -> Self {
        Self::Connection(error)
    }
}

impl<A> From<&Error<A>> for numbers::ErrorCode {
    fn from(error: &Error<A>) -> Self {
        match error {
            Error::Connection(cause) => cause.code(),
            Error::Application(_) => Self::InternalError,
        }
    }
}
use crate::frame::numbers;

