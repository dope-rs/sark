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

impl<A: fmt::Debug> Error<A> {
    pub fn report<C, R>(&self, report: &mut R, scope: Scope<C, stream::Key>)
    where
        R: Report<C, stream::Key, crate::conn::Error>,
    {
        match self {
            Self::Connection(error) => report.protocol(scope, error),
            Self::Application(error) => report.external(scope, error),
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
use std::fmt;

use sark_core::life::session::report::{Report, Scope};

use crate::{frame::numbers, stream};
