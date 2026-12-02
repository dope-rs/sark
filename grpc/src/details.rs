use std::{convert::Infallible, num::NonZero, ops};

use dope::core::driver::schedule::clock;
use o3::{
    buffer::{pool, storage, write::consume},
    depot::{
        arena::slab::{self, key},
        heap,
        queue::pool::Missing,
    },
    mem::Rejected,
};
use prost::encoding::{self, DecodeContext, int32};
use sark_core::{
    deadline,
    manifold::{client::event, schedule},
};
use sark_h2::{conn, stream};
use sark_http::{
    field::{
        base64,
        metadata::{lower::plain, map, packed::prefix},
        text::percent::{self, decoder},
    },
    payload::response::status,
};

use crate::{
    Reason, Status,
    client::receive,
    message, metadata,
    protocol::{
        request::timeout,
        section::{self, seal},
    },
    status::repr::Repr,
};

/// Borrowed local diagnostics. The status continues to own every failure cause.
#[derive(Debug)]
pub enum Diagnostic<'a> {
    Binary {
        field: Binary,
        error: &'a base64::Error,
    },
    RichStatus(&'a RichStatus),
    SectionCapacity,
    SectionPrefix {
        actual: usize,
        required: usize,
    },
    SectionStored(Fault),
    FoldPrefix(&'a prefix::Error),
    TextBounds {
        capacity: usize,
        source: &'a ops::Range<usize>,
        destination: usize,
    },
    Local {
        code: crate::Code,
        reason: Reason,
    },
    HttpStatus(status::Code),
    Length {
        reason: Reason,
        actual: usize,
    },
    Capacity {
        reason: Reason,
        error: &'a consume::Error,
    },
    Budget(Budget),
    Claim(Claim<'a>),
    Metadata(&'a metadata::Error),
    Message(&'a message::Error),
    Decode(&'a prost::DecodeError),
    Alloc(&'a storage::AllocError),
    Pool(&'a pool::CreateError),
    Lane(&'a Missing),
    Fields(&'a plain::Error),
    Pack(&'a map::Error),
    Connection(&'a conn::Error),
    Settle {
        terminal: &'a conn::Error,
        stream: stream::Key,
    },
    Timeout(&'a timeout::Error),
    Clock(&'a clock::Range),
    DeadlineBook(&'a heap::Error),
    Deadline(&'a deadline::Error<stream::Key>),
    Reset(&'a event::Reset),
    TextInput {
        actual: usize,
    },
    TextEscape {
        current: usize,
    },
    Insert {
        cause: &'a schedule::Insert<stream::Key, ()>,
        reset: &'a Result<(), stream::Key>,
    },
    Wire {
        code: crate::Code,
        message: Option<&'a str>,
        details: Option<&'a [u8]>,
        metadata: metadata::View<'a>,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum Budget {
    Bytes { buffered: usize, released: usize },
    Messages { buffered: usize, released: usize },
}

#[derive(Debug)]
pub enum Action {
    Completion,
    Stream,
    Event,
    Link,
}

#[derive(Debug)]
pub enum Claim<'a> {
    Duplicate(usize),
    Ready(usize),
    Key {
        action: Action,
        index: u32,
        generation: NonZero<u32>,
        observation: key::Observation<{ u32::MAX }, &'a Infallible, &'a ()>,
    },
    Closed {
        index: u32,
        generation: NonZero<u32>,
    },
    UnaryCapacity(slab::Vacancy),
    StreamCapacity(slab::Vacancy),
    ReadyCapacity(slab::Vacancy),
    EventCapacity(slab::Vacancy),
}

impl<'a> From<&'a Status> for Diagnostic<'a> {
    fn from(status: &'a Status) -> Self {
        match &status.repr {
            Repr::RichStatus(error) => Self::RichStatus(error),
            Repr::Local { code, reason } => Self::Local {
                code: *code,
                reason: *reason,
            },
            Repr::HttpStatus(code) => Self::HttpStatus(*code),
            Repr::Length { reason, actual } => Self::Length {
                reason: *reason,
                actual: *actual,
            },
            Repr::Capacity { reason, error } => Self::Capacity {
                reason: *reason,
                error,
            },
            Repr::Budget(error) => Self::Budget(*error),
            Repr::Claim(error) => Self::Claim(error.into()),
            Repr::Section(error) => match error {
                seal::Error::Fold(section::Failure::Binary { field, error }) => Self::Binary {
                    field: *field,
                    error,
                },
                seal::Error::Fold(section::Failure::Capacity) => Self::SectionCapacity,
                seal::Error::Fold(section::Failure::Timeout(error)) => Self::Timeout(error),
                seal::Error::Fold(section::Failure::Prefix(error)) => Self::FoldPrefix(error),
                seal::Error::Fold(section::Failure::Message(error)) => match error {
                    decoder::Error::Bounds {
                        capacity,
                        source,
                        destination: dst,
                    } => Self::TextBounds {
                        capacity: *capacity,
                        source,
                        destination: *dst,
                    },
                },
                seal::Error::Prefix { actual, required } => Self::SectionPrefix {
                    actual: *actual,
                    required: *required,
                },
                seal::Error::Stored(fault) => Self::SectionStored(*fault),
            },
            Repr::Metadata(error) => Self::Metadata(error),
            Repr::Message(error) => Self::Message(error),
            Repr::Decode(error) => Self::Decode(error),
            Repr::Alloc(error) => Self::Alloc(error),
            Repr::Pool(error) => Self::Pool(error),
            Repr::Lane(error) => Self::Lane(error),
            Repr::Fields(error) => Self::Fields(error),
            Repr::Pack(error) => Self::Pack(error),
            Repr::Connection(error) => Self::Connection(error),
            Repr::Settle { terminal, stream } => Self::Settle {
                terminal,
                stream: *stream,
            },
            Repr::Clock(error) => Self::Clock(error),
            Repr::DeadlineBook(error) => Self::DeadlineBook(error),
            Repr::Deadline(error) => Self::Deadline(error),
            Repr::Reset(error) => Self::Reset(error),
            Repr::Text(percent::Error::Input { actual }) => Self::TextInput { actual: *actual },
            Repr::Text(percent::Error::Escape { current }) => {
                Self::TextEscape { current: *current }
            }
            Repr::Insert { cause, reset } => Self::Insert { cause, reset },
            Repr::Wire(_) => Self::Wire {
                code: status.code(),
                message: status.message(),
                details: status.details(),
                metadata: status.metadata(),
            },
        }
    }
}

/// The wire field whose Base64 admission failed.
#[derive(Clone, Copy, Debug)]
pub enum Binary {
    Metadata,
    Details,
}

impl Binary {
    pub(crate) const fn code(self, error: &base64::Error) -> crate::Code {
        match error {
            base64::Error::Source { .. } | base64::Error::Output { .. } => crate::Code::Internal,
            base64::Error::Length { .. }
            | base64::Error::Byte { .. }
            | base64::Error::Padding { .. } => match self {
                Self::Metadata => crate::Code::InvalidArgument,
                Self::Details => crate::Code::Internal,
            },
        }
    }
}

/// A decoded status-details value must agree with its enclosing status.
#[derive(Debug)]
pub enum RichStatus {
    Ok,
    Code { status: crate::Code, details: i32 },
    Decode(prost::DecodeError),
}

impl<'a> From<&'a receive::Error> for Claim<'a> {
    fn from(error: &'a receive::Error) -> Self {
        match error {
            receive::Error::Completion(error) => Self::key(Action::Completion, error),
            receive::Error::Duplicate(index) => Self::Duplicate(*index),
            receive::Error::Ready(index) => Self::Ready(*index),
            receive::Error::Stream(error) => Self::key(Action::Stream, error),
            receive::Error::Event(error) => Self::key(Action::Event, error),
            receive::Error::Link(error) => Self::key(Action::Link, error),
            receive::Error::Closed { key } => Self::Closed {
                index: key.index(),
                generation: key.generation().nonzero(),
            },
            receive::Error::UnaryCapacity(cause) => Self::UnaryCapacity(*cause),
            receive::Error::StreamCapacity(cause) => Self::StreamCapacity(*cause),
            receive::Error::ReadyCapacity(cause) => Self::ReadyCapacity(*cause),
            receive::Error::EventCapacity(cause) => Self::EventCapacity(*cause),
        }
    }
}

impl<'a> Claim<'a> {
    fn key<T>(
        action: Action,
        error: &'a Rejected<key::Handle<T>, key::Observation<{ u32::MAX }, Infallible>>,
    ) -> Self {
        let key = error.value();
        Self::Key {
            action,
            index: key.index(),
            generation: key.generation().nonzero(),
            observation: error.error().as_ref(),
        }
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Fault {
    #[default]
    None,
    Duplicate,
    Method,
    Path,
    HttpStatus,
    ContentType,
    Te,
    GrpcStatus,
    Message,
    Details,
    Metadata,
    Capacity,
    DuplicateStatus,
    RequestEncoding,
    ResponseEncoding,
}

impl Fault {
    pub(crate) const fn code(self) -> crate::Code {
        match self {
            Self::Path | Self::Method | Self::RequestEncoding => crate::Code::Unimplemented,
            Self::HttpStatus | Self::ContentType => crate::Code::Unknown,
            Self::Duplicate | Self::DuplicateStatus | Self::Te | Self::Metadata => {
                crate::Code::InvalidArgument
            }
            Self::None
            | Self::GrpcStatus
            | Self::Message
            | Self::Details
            | Self::Capacity
            | Self::ResponseEncoding => crate::Code::Internal,
        }
    }
}

impl RichStatus {
    pub(crate) fn check(status: crate::Code, mut bytes: &[u8]) -> Result<(), Self> {
        if status == crate::Code::Ok {
            return Err(Self::Ok);
        }
        let mut code = 0;
        while !bytes.is_empty() {
            let (tag, wire) = encoding::decode_key(&mut bytes).map_err(Self::Decode)?;
            if tag == 1 {
                let mut value = 0;
                int32::merge(wire, &mut value, &mut bytes, DecodeContext::default())
                    .map_err(Self::Decode)?;
                code = value;
            } else {
                encoding::skip_field(wire, tag, &mut bytes, DecodeContext::default())
                    .map_err(Self::Decode)?;
            }
        }
        if code != i32::from(status.into_u8()) {
            return Err(Self::Code {
                status,
                details: code,
            });
        }
        Ok(())
    }
}
