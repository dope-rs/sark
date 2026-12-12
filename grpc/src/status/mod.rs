use std::mem;

use client::receive;
use dope::core::driver::schedule::clock;
use o3::{
    buffer::{pool, storage, write::consume},
    depot::{
        heap::{self, keyed},
        queue::pool::Missing,
    },
};
use sark_core::manifold::{client::event, schedule, stream::Section};
use sark_h2::{conn, stream};
use sark_http::{
    field::{
        metadata::{Metadata, block, lower::plain, map},
        text::percent,
    },
    payload::response::status,
};

use crate::{
    Retained, client, details, message, metadata,
    protocol::section::{self, Terminal, Trailers, seal},
};

pub(crate) mod repr;
use repr::Repr;

use crate::Reason;

#[derive(Debug)]
pub struct Status {
    pub(crate) repr: Repr,
}

impl Status {
    pub(crate) const fn new(code: crate::Code, reason: Reason) -> Self {
        Self {
            repr: Repr::Local { code, reason },
        }
    }

    pub(crate) const fn reset(reason: event::Reset) -> Self {
        Self {
            repr: Repr::Reset(reason),
        }
    }

    pub(crate) const fn capacity(reason: Reason, error: consume::Error) -> Self {
        Self {
            repr: Repr::Capacity { reason, error },
        }
    }

    pub(crate) const fn claim(error: receive::Error) -> Self {
        Self {
            repr: Repr::Claim(error),
        }
    }

    pub const fn from_code(code: crate::Code) -> Self {
        Self::new(code, Reason::None)
    }

    pub(crate) const fn length(reason: Reason, actual: usize) -> Self {
        Self {
            repr: Repr::Length { reason, actual },
        }
    }

    pub const fn ok() -> Self {
        Self::from_code(crate::Code::Ok)
    }

    pub fn code(&self) -> crate::Code {
        match &self.repr {
            Repr::HttpStatus(status) => match status.as_u16() {
                400 => crate::Code::Internal,
                401 => crate::Code::Unauthenticated,
                403 => crate::Code::PermissionDenied,
                404 => crate::Code::Unimplemented,
                429 | 502 | 503 | 504 => crate::Code::Unavailable,
                _ => crate::Code::Unknown,
            },
            Repr::RichStatus(_) => crate::Code::Internal,
            Repr::Insert { cause, reset } => match (cause, reset) {
                (schedule::Insert::Full { .. }, Ok(())) => crate::Code::ResourceExhausted,
                (schedule::Insert::Full { .. }, Err(_))
                | (schedule::Insert::Occupied { .. } | schedule::Insert::Excluded { .. }, _) => {
                    crate::Code::Internal
                }
            },
            Repr::Local { code, .. } => *code,
            Repr::Metadata(_) => crate::Code::Internal,
            Repr::Message(error) => error.code(),
            Repr::Decode(_) => crate::Code::Internal,
            Repr::Connection(error) => match event::Classify::kind(error) {
                event::Error::Unavailable => crate::Code::Unavailable,
                event::Error::Blocked | event::Error::Capacity => crate::Code::ResourceExhausted,
                event::Error::Protocol => crate::Code::Internal,
            },
            Repr::Reset(reason) => match reason {
                event::Reset::Cancelled => crate::Code::Cancelled,
                event::Reset::Refused => crate::Code::Unavailable,
                event::Reset::ResourceExhausted => crate::Code::ResourceExhausted,
                event::Reset::InadequateSecurity => crate::Code::PermissionDenied,
                event::Reset::Internal | event::Reset::Other => crate::Code::Internal,
            },
            Repr::Settle { .. }
            | Repr::Lane(_)
            | Repr::Clock(_)
            | Repr::DeadlineBook(_)
            | Repr::Deadline(_) => crate::Code::Internal,
            Repr::Budget(error) => match error {
                details::Budget::Bytes { .. } | details::Budget::Messages { .. } => {
                    crate::Code::Internal
                }
            },
            Repr::Claim(error) => match error {
                receive::Error::UnaryCapacity(_)
                | receive::Error::StreamCapacity(_)
                | receive::Error::ReadyCapacity(_)
                | receive::Error::EventCapacity(_) => crate::Code::ResourceExhausted,
                receive::Error::Completion(_)
                | receive::Error::Duplicate(_)
                | receive::Error::Ready(_)
                | receive::Error::Stream(_)
                | receive::Error::Closed { .. }
                | receive::Error::Event(_)
                | receive::Error::Link(_) => crate::Code::Internal,
            },
            Repr::Section(error) => error.code(),
            Repr::Text(percent::Error::Input { .. } | percent::Error::Escape { .. }) => {
                crate::Code::Internal
            }
            Repr::Alloc(_) | Repr::Pool(_) | Repr::Capacity { .. } | Repr::Fields(_) => {
                crate::Code::ResourceExhausted
            }
            Repr::Pack(_) | Repr::Length { .. } => crate::Code::Internal,
            Repr::Wire(wire) => wire.code(),
        }
    }

    pub fn message(&self) -> Option<&str> {
        self.repr.wire().and_then(Trailers::message)
    }

    pub fn metadata(&self) -> metadata::View<'_> {
        self.repr.wire().map_or_else(metadata::View::empty, |wire| {
            metadata::View::from(wire.owner())
        })
    }

    pub fn details(&self) -> Option<&[u8]> {
        self.repr.wire().and_then(Trailers::details)
    }

    pub fn from_fields<S: Metadata + ?Sized>(fields: &S) -> Result<Self, Self> {
        let owner = section::build::<block::Response, _>(fields, block::Kind::Trailers)?;
        Self::from_owner(owner, Section::Trailing, None)
    }

    pub(crate) fn from_owner(
        owner: Retained,
        section: Section,
        initial: Option<status::Code>,
    ) -> Result<Self, Self> {
        Ok(match Terminal::new(owner, section, initial)? {
            Terminal::Trailers(wire) => Self {
                repr: Repr::Wire(wire),
            },
            Terminal::Http(status) => Self::from(status),
        })
    }
}

impl From<status::Code> for Status {
    fn from(status: status::Code) -> Self {
        Self {
            repr: Repr::HttpStatus(status),
        }
    }
}

impl From<details::Budget> for Status {
    fn from(error: details::Budget) -> Self {
        Self {
            repr: Repr::Budget(error),
        }
    }
}

impl From<details::RichStatus> for Status {
    fn from(error: details::RichStatus) -> Self {
        Self {
            repr: Repr::RichStatus(error),
        }
    }
}

impl From<seal::Error> for Status {
    fn from(error: seal::Error) -> Self {
        Self {
            repr: Repr::Section(error),
        }
    }
}

impl From<percent::Error> for Status {
    fn from(error: percent::Error) -> Self {
        Self {
            repr: Repr::Text(error),
        }
    }
}

impl From<metadata::Error> for Status {
    fn from(error: metadata::Error) -> Self {
        Self {
            repr: Repr::Metadata(error),
        }
    }
}

impl From<message::Error> for Status {
    fn from(error: message::Error) -> Self {
        Self {
            repr: Repr::Message(error),
        }
    }
}

impl From<prost::DecodeError> for Status {
    fn from(error: prost::DecodeError) -> Self {
        Self {
            repr: Repr::Decode(error),
        }
    }
}

impl From<pool::CreateError> for Status {
    fn from(error: pool::CreateError) -> Self {
        Self {
            repr: Repr::Pool(error),
        }
    }
}

impl From<Missing> for Status {
    fn from(error: Missing) -> Self {
        Self {
            repr: Repr::Lane(error),
        }
    }
}

impl From<storage::AllocError> for Status {
    fn from(error: storage::AllocError) -> Self {
        Self {
            repr: Repr::Alloc(error),
        }
    }
}

impl From<consume::Error> for Status {
    fn from(error: consume::Error) -> Self {
        Self::capacity(Reason::FieldCapacity, error)
    }
}

impl From<plain::Error> for Status {
    fn from(error: plain::Error) -> Self {
        Self {
            repr: Repr::Fields(error),
        }
    }
}

impl From<map::Error> for Status {
    fn from(error: map::Error) -> Self {
        Self {
            repr: Repr::Pack(error),
        }
    }
}

impl Status {
    pub(crate) fn settle(terminal: conn::Error, stream: stream::Key) -> Self {
        Self {
            repr: Repr::Settle { terminal, stream },
        }
    }
}

impl From<conn::Error> for Status {
    fn from(error: conn::Error) -> Self {
        Self {
            repr: Repr::Connection(error),
        }
    }
}

impl From<clock::Range> for Status {
    fn from(error: clock::Range) -> Self {
        Self {
            repr: Repr::Clock(error),
        }
    }
}

impl From<heap::Error> for Status {
    fn from(error: heap::Error) -> Self {
        Self {
            repr: Repr::DeadlineBook(error),
        }
    }
}

impl From<keyed::Error<stream::Key>> for Status {
    fn from(error: keyed::Error<stream::Key>) -> Self {
        Self {
            repr: Repr::Deadline(error),
        }
    }
}

impl Status {
    pub(crate) fn insert(
        cause: schedule::Insert<stream::Key, ()>,
        reset: Result<(), stream::Key>,
    ) -> Self {
        Self {
            repr: Repr::Insert { cause, reset },
        }
    }
}

const _: () = assert!(mem::size_of::<Status>() <= mem::size_of::<(conn::Error, stream::Key, u8)>());
