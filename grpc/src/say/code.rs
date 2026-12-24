use sark::reply;

/// how a call ended, by the numbers of gRPC
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

impl From<sark::Status> for Code {
    fn from(status: sark::Status) -> Self {
        match status.code().get() {
            400 => Self::InvalidArgument,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            409 => Self::Aborted,
            412 => Self::FailedPrecondition,
            416 => Self::OutOfRange,
            429 => Self::ResourceExhausted,
            499 => Self::Cancelled,
            501 => Self::Unimplemented,
            503 => Self::Unavailable,
            504 => Self::DeadlineExceeded,
            _ => Self::Internal,
        }
    }
}

impl reply::Headers for Code {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        if matches!(self, Self::Ok) {
            use crate::say::done::Done;
            return Done.write(lines);
        }
        lines.field(
            &const {
                use sark::{header, reply::Field};
                Field::new(header!("grpc-status"))
            },
            &(*self as u8),
        );
    }
}
