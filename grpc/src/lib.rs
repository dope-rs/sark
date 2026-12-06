pub use o3;
use o3::buffer::{pool, storage};
use sark_http::{field, literal};

pub mod client;
pub mod details;
pub mod encode;
pub mod message;
pub mod metadata;
pub mod protocol;
pub mod server;
mod status;

pub use status::Status;

pub trait Codec {
    type Encode: ?Sized;
    type Decode<'d>;

    fn encode(
        &mut self,
        item: &Self::Encode,
        target: pool::Span,
    ) -> Result<storage::Shared, Status>;

    fn decode<'d>(&mut self, frame: message::Frame<'d>) -> Result<Self::Decode<'d>, Status>;
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[repr(u8)]
pub enum Code {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

const CODES: [field::Value<&[u8]>; 17] = [
    literal!(field::Value::try_bytes(b"0")),
    literal!(field::Value::try_bytes(b"1")),
    literal!(field::Value::try_bytes(b"2")),
    literal!(field::Value::try_bytes(b"3")),
    literal!(field::Value::try_bytes(b"4")),
    literal!(field::Value::try_bytes(b"5")),
    literal!(field::Value::try_bytes(b"6")),
    literal!(field::Value::try_bytes(b"7")),
    literal!(field::Value::try_bytes(b"8")),
    literal!(field::Value::try_bytes(b"9")),
    literal!(field::Value::try_bytes(b"10")),
    literal!(field::Value::try_bytes(b"11")),
    literal!(field::Value::try_bytes(b"12")),
    literal!(field::Value::try_bytes(b"13")),
    literal!(field::Value::try_bytes(b"14")),
    literal!(field::Value::try_bytes(b"15")),
    literal!(field::Value::try_bytes(b"16")),
];

struct Success;

impl field::Constant for Success {
    const ENTRY: field::Entry<'static> = Code::Ok.entry();
}

impl field::Source for Code {
    const SECTION_SIZE: Option<usize> = Some(protocol::list_size(Code::Unauthenticated.entry()));

    fn emit<'field, Out: field::Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        match self {
            Code::Ok => sink.constant::<Success>(),
            _ => sink.entry(self.entry()),
        }
    }
}

impl Code {
    const fn entry(&self) -> field::Entry<'_> {
        field::Entry::new(
            literal!(field::Lower::try_bytes(b"grpc-status")),
            CODES[*self as usize],
        )
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            0 => Self::Ok,
            1 => Self::Cancelled,
            2 => Self::Unknown,
            3 => Self::InvalidArgument,
            4 => Self::DeadlineExceeded,
            5 => Self::NotFound,
            6 => Self::AlreadyExists,
            7 => Self::PermissionDenied,
            8 => Self::ResourceExhausted,
            9 => Self::FailedPrecondition,
            10 => Self::Aborted,
            11 => Self::OutOfRange,
            12 => Self::Unimplemented,
            13 => Self::Internal,
            14 => Self::Unavailable,
            15 => Self::DataLoss,
            16 => Self::Unauthenticated,
            _ => return None,
        })
    }

    pub const fn into_u8(self) -> u8 {
        self as u8
    }

    pub(crate) fn parse_span(input: record::Span<'_>) -> Option<Self> {
        if input.is_empty() || input.len() > 2 {
            return None;
        }
        let mut value = 0u8;
        for byte in input.iter().copied() {
            if !byte.is_ascii_digit() {
                return None;
            }
            value = value * 10 + (byte - b'0');
        }
        Self::from_u8(value)
    }
}
use sark_http::field::metadata::{
    map::record,
    section::{self, rules},
};

use crate::protocol::section::PREFIX;

type FieldPlan<S = ()> = rules::RetainRaw<PREFIX, S>;
type Retained = <FieldPlan as section::Policy>::Block;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    None,
    ConnectionDraining,
    ShutdownPending,
    ShutdownFailed,
    BidiSendConsumed,
    BidiConsumed,
    Compression,
    EventUnknown,
    HeaderCapacity,
    HeaderBounds,
    IngressAccounting,
    MessageLarge,
    PathDetached,
    EarlyStatus,
    FieldSection,
    Path,
    CallState,
    StatusMissing,
    PendingResponseCapacity,
    ReplyInactive,
    ReplyUnknown,
    ReplyFailed,
    RequestUnknown,
    RetainedCapacity,
    RequestOwners,
    RequestConsumed,
    RequestClosed,
    ResetUnknown,
    ResponseCancelled,
    TerminalUnknown,
    TrailersWithoutEnd,
    UnaryConsumed,
    UnaryResponseMany,
    UnaryResponse,
    LiveMessage,
    LiveMessages,
    PendingRequests,
    ResponsePerTurn,
    StaleStream,
    OutputComplete,
    TrailingMetadata,
    MetadataCommitted,
    FieldCapacity,
}
