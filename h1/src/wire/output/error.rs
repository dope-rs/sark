use core::mem;

use o3::buffer::{
    storage::{AllocError, BuildError},
    write::consume,
};
use sark_http::{
    h1::{
        codec::canned,
        head::{line::Version, request::Coding},
    },
    payload::{
        compress, owned,
        response::{exact, status::Code},
    },
};

use crate::wire::{parsing::Reason, response};

/// Exact leaf failure while encoding or retaining an HTTP/1 response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Wire(response::Error),
    Overflow { base: usize, added: usize },
    Encoding { actual: usize },
    Size(exact::Overflow),
    Build(BuildError<consume::Error>),
    Owner(owned::Error),
    Informational(Code),
    Tunnel(Code),
    StreamingVersion(Version),
    StreamLength { remaining: u64, offered: usize },
    Compression(compress::Error),
    NotAcceptable(Coding),
}

impl Error {
    pub fn reason<'a>(&self) -> Reason<'a> {
        match self {
            Self::Build(BuildError::Storage(AllocError::Alloc(_)))
            | Self::Owner(owned::Error::Retain(_))
            | Self::Owner(owned::Error::Storage(AllocError::Alloc(_)))
            | Self::Owner(owned::Error::Build(BuildError::Storage(AllocError::Alloc(_))))
            | Self::Compression(compress::Error::Exhausted) => {
                Reason::capacity(canned::SERVICE_UNAVAILABLE)
            }
            Self::Wire(_)
            | Self::Overflow { .. }
            | Self::Encoding { .. }
            | Self::Size(_)
            | Self::Build(_)
            | Self::Owner(_)
            | Self::Compression(_)
            | Self::StreamLength { .. }
            | Self::Informational(_)
            | Self::Tunnel(_)
            | Self::StreamingVersion(_) => Reason::application(canned::INTERNAL_SERVER_ERROR),
            Self::NotAcceptable(_) => Reason::protocol(canned::NOT_ACCEPTABLE),
        }
    }
}

impl From<Error> for crate::wire::Failure {
    fn from(error: Error) -> Self {
        Self::Output(error)
    }
}

impl From<response::Error> for Error {
    fn from(error: response::Error) -> Self {
        Self::Wire(error)
    }
}

impl From<BuildError<consume::Error>> for Error {
    fn from(error: BuildError<consume::Error>) -> Self {
        Self::Build(error)
    }
}

impl From<owned::Error> for Error {
    fn from(error: owned::Error) -> Self {
        Self::Owner(error)
    }
}

const _: () = assert!(mem::size_of::<Error>() <= 5 * mem::size_of::<usize>());
