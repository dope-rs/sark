use crate::request;
use std::{error, fmt};

/// what is wrong with a text, at which byte, and in which member
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub cause: request::Invalid,
    pub at: usize,
    pub name: Option<&'static str>,
}

impl Error {
    pub(super) const fn new((at, cause): (usize, request::Invalid)) -> Self {
        Self {
            cause,
            at,
            name: None,
        }
    }

    pub(super) fn behind(self, last: Option<&'static str>) -> Self {
        match last {
            Some(name) if self.cause == request::Invalid::Number => self.of(name),
            _ => self,
        }
    }

    #[cold]
    pub fn within<T>(self, name: &'static str) -> Result<T, Self> {
        Err(self.of(name))
    }

    #[cold]
    pub fn of(self, name: &'static str) -> Self {
        Self {
            name: self.name.or(Some(name)),
            ..self
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid JSON at byte {}: {}", self.at, self.cause)?;
        match self.name {
            Some(name) => write!(f, " ({name})"),
            None => Ok(()),
        }
    }
}

impl error::Error for Error {}

impl From<Error> for crate::Refusal {
    fn from(error: Error) -> Self {
        use crate::request::Wrong;
        if error.cause == request::Invalid::Room {
            return Self::Busy;
        }
        Self::Wrong(Wrong {
            name: if error.cause.is_broken() {
                "body"
            } else {
                error.name.unwrap_or("body")
            },
            cause: error.cause,
        })
    }
}
