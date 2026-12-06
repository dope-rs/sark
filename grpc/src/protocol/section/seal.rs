use core::{ops, time::Duration};

use sark_http::{
    field::{
        head,
        metadata::{block, map::record, section::rules},
    },
    payload::response::status,
};

use crate::{
    details::Fault,
    protocol::{
        request::{self, timeout},
        section::{Failure, GRPC_MEDIA_TYPE},
    },
};

pub(super) const LEN: usize = size_of::<Header>();

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Observation {
    First,
    Duplicate,
}

#[repr(u16)]
#[derive(Clone, Copy)]
pub(super) enum Flag {
    Method = 1 << 0,
    Path = 1 << 1,
    Authority = 1 << 2,
    HttpStatus = 1 << 3,
    ContentType = 1 << 4,
    Te = 1 << 5,
    GrpcStatus = 1 << 6,
    Message = 1 << 7,
    Details = 1 << 8,
    Timeout = 1 << 10,
    Encoding = 1 << 11,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Span {
    pub(super) start: u32,
    pub(super) len: u32,
}

impl Span {
    pub(super) fn from_range(range: ops::Range<usize>) -> Option<Self> {
        let start = range.start + LEN;
        let len = range.len();
        if start >= u32::MAX as usize || len > u32::MAX as usize {
            return None;
        }
        Some(Self {
            start: start as u32,
            len: len as u32,
        })
    }
}

#[repr(C, packed)]
pub(in crate::protocol) struct Header {
    pub(in crate::protocol) grpc: bool,
    pub(super) code: u8,
    pub(super) first: Span,
    pub(super) second: Span,
    pub(in crate::protocol) http: Option<status::Code>,
    value: u32,
    unit: timeout::Unit,
}

impl Header {
    pub(in crate::protocol) fn code(&self) -> Option<crate::Code> {
        crate::Code::from_u8(self.code)
    }

    pub(in crate::protocol) fn has_status(&self) -> bool {
        self.code != u8::MAX || self.first.start != 0 || self.second.start != 0
    }

    pub(in crate::protocol) fn timeout(&self) -> Option<Duration> {
        timeout::Value {
            value: self.value,
            unit: self.unit,
        }
        .duration()
    }
}

#[derive(Debug)]
pub(crate) enum Error {
    Fold(Failure),
    Stored(Fault),
}

impl Error {
    pub(crate) const fn code(&self) -> crate::Code {
        match self {
            Self::Stored(fault) => fault.code(),
            Self::Fold(error) => error.code(),
        }
    }
}

pub(super) struct Seal<'a> {
    pub(super) header: &'a mut Header,
    kind: block::Kind,
    fault: Fault,
    flags: u16,
}

impl<'a> Seal<'a> {
    pub(super) fn new(header: &'a mut Header, kind: block::Kind) -> Self {
        header.code = u8::MAX;
        Self {
            header,
            kind,
            fault: Fault::None,
            flags: 0,
        }
    }

    pub(super) fn observe(&mut self, flag: Flag) -> Observation {
        let bit = flag as u16;
        let outcome = if self.flags & bit == 0 {
            Observation::First
        } else {
            Observation::Duplicate
        };
        self.flags |= bit;
        outcome
    }

    pub(super) const fn has_flag(&self, flag: Flag) -> bool {
        self.flags & flag as u16 != 0
    }

    pub(super) fn fault(&mut self, fault: Fault) {
        if self.fault == Fault::None {
            self.fault = fault;
        }
    }

    pub(super) const fn into_fault(self) -> Fault {
        self.fault
    }

    pub(super) const fn has_fault(&self) -> bool {
        !matches!(self.fault, Fault::None)
    }

    pub(super) const fn kind(&self) -> block::Kind {
        self.kind
    }

    pub(super) fn set_timeout(&mut self, timeout: timeout::Value) {
        self.header.value = timeout.value;
        self.header.unit = timeout.unit;
    }

    pub(super) fn is_non_ok(&self) -> bool {
        self.header
            .http
            .is_some_and(|status| status != status::Code::OK)
    }

    pub(super) fn is_info(&self) -> bool {
        self.header.http.is_some_and(|status| status.is_info())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Field {
    Ignore,
    Copy,
    Text,
    Binary,
    Method,
    Scheme,
    Path,
    Authority,
    HttpStatus,
    ContentType,
    Encoding,
    Te,
    GrpcStatus,
    Message,
    Details,
}

impl Seal<'_> {
    pub(super) fn field<C: block::Initial>(
        &mut self,
        name: record::Span<'_>,
        value: record::Span<'_>,
    ) -> Result<Field, timeout::Error> {
        if self.has_fault() || (self.is_info() && !name.starts_with(b":")) {
            return Ok(Field::Ignore);
        }
        if C::REQUEST && self.kind() == block::Kind::Initial && name.is_equal(b"grpc-timeout") {
            if self.observe(Flag::Timeout) == Observation::Duplicate {
                return Err(timeout::Error::Duplicate);
            }
            self.set_timeout(timeout::Value::parse(value)?);
            return Ok(Field::Copy);
        }
        let field = self.classify::<C>(name, block::Name::from_span(name).head());
        self.validate::<C>(field, value);
        Ok(field)
    }

    fn classify<C: block::Initial>(&mut self, name: record::Span<'_>, known: head::Name) -> Field {
        let (field, flag) = match known {
            head::Name::Method => (Field::Method, Some(Flag::Method)),
            head::Name::Scheme => (Field::Scheme, None),
            head::Name::Path => (Field::Path, Some(Flag::Path)),
            head::Name::Authority => (Field::Authority, Some(Flag::Authority)),
            head::Name::Status => (Field::HttpStatus, Some(Flag::HttpStatus)),
            head::Name::Te => (Field::Te, Some(Flag::Te)),
            head::Name::Regular if name.is_equal(b"content-type") => {
                (Field::ContentType, Some(Flag::ContentType))
            }
            head::Name::Regular if name.is_equal(b"grpc-encoding") => {
                (Field::Encoding, Some(Flag::Encoding))
            }
            head::Name::Regular if name.is_equal(b"grpc-status") => {
                (Field::GrpcStatus, Some(Flag::GrpcStatus))
            }
            head::Name::Regular if name.is_equal(b"grpc-message") => {
                (Field::Message, Some(Flag::Message))
            }
            head::Name::Regular if name.is_equal(b"grpc-status-details-bin") => {
                (Field::Details, Some(Flag::Details))
            }
            head::Name::Regular => match crate::metadata::Metadata::check_span(name) {
                Ok(crate::metadata::Encoding::Ascii) => (Field::Text, None),
                Ok(crate::metadata::Encoding::Binary) => (Field::Binary, None),
                Err(crate::metadata::Error::ReservedName) => (
                    if name.starts_with(b"grpc-") {
                        Field::Ignore
                    } else {
                        Field::Text
                    },
                    None,
                ),
                Err(
                    crate::metadata::Error::EmptyName
                    | crate::metadata::Error::InvalidName { .. }
                    | crate::metadata::Error::EmptyValue
                    | crate::metadata::Error::InvalidValue { .. }
                    | crate::metadata::Error::Pack(_),
                ) => {
                    self.fault(Fault::Metadata);
                    (Field::Ignore, None)
                }
            },
            _ => (
                if name.starts_with(b":") {
                    Field::Copy
                } else {
                    Field::Text
                },
                None,
            ),
        };
        let allowed = match field {
            Field::Method | Field::Scheme | Field::Path | Field::Authority | Field::Te => {
                C::REQUEST && self.kind() == block::Kind::Initial
            }
            Field::HttpStatus => !C::REQUEST && self.kind() == block::Kind::Initial,
            Field::ContentType | Field::Encoding => self.kind() == block::Kind::Initial,
            Field::GrpcStatus | Field::Message | Field::Details => {
                !C::REQUEST && matches!(self.kind(), block::Kind::Initial | block::Kind::Trailers)
            }
            Field::Ignore | Field::Copy | Field::Text | Field::Binary => true,
        };
        if !allowed {
            self.fault(Fault::Metadata);
            return Field::Ignore;
        }
        if flag.is_some_and(|flag| self.observe(flag) == Observation::Duplicate) {
            self.fault(match field {
                Field::GrpcStatus => Fault::DuplicateStatus,
                _ => Fault::Duplicate,
            });
            Field::Ignore
        } else {
            field
        }
    }

    fn validate<C: block::Initial>(&mut self, field: Field, value: record::Span<'_>) {
        let valid = match field {
            Field::Method => value.is_equal(b"POST"),
            Field::Scheme => value.is_equal(b"http") || value.is_equal(b"https"),
            Field::Path => request::is_path(value.iter()),
            Field::HttpStatus => match Self::http_status(value) {
                Some(status) => {
                    self.header.http = Some(status);
                    true
                }
                None => false,
            },
            Field::ContentType => {
                let grpc = rules::matches_media_type(value, GRPC_MEDIA_TYPE);
                if grpc {
                    self.header.grpc = true;
                }
                grpc || self.is_non_ok()
            }
            Field::Te => value.is_equal(b"trailers"),
            Field::Encoding => value.is_equal(b"identity"),
            Field::GrpcStatus => match crate::Code::parse_span(value) {
                Some(code) => {
                    self.header.code = code.into_u8();
                    true
                }
                None => false,
            },
            Field::Ignore
            | Field::Copy
            | Field::Text
            | Field::Binary
            | Field::Authority
            | Field::Message
            | Field::Details => true,
        };
        if !valid {
            let fault = match field {
                Field::Method => Fault::Method,
                Field::Path => Fault::Path,
                Field::HttpStatus => Fault::HttpStatus,
                Field::ContentType => Fault::ContentType,
                Field::Encoding => {
                    if C::REQUEST {
                        Fault::RequestEncoding
                    } else {
                        Fault::ResponseEncoding
                    }
                }
                Field::Te => Fault::Te,
                Field::GrpcStatus => Fault::GrpcStatus,
                Field::Scheme | Field::Text | Field::Binary => Fault::Metadata,
                _ => Fault::Capacity,
            };
            self.fault(fault);
        }
    }

    fn http_status(value: record::Span<'_>) -> Option<status::Code> {
        let mut bytes = value.iter().copied();
        match (bytes.next(), bytes.next(), bytes.next(), bytes.next()) {
            (
                Some(hundreds @ b'0'..=b'9'),
                Some(tens @ b'0'..=b'9'),
                Some(ones @ b'0'..=b'9'),
                None,
            ) => {
                let value = u16::from(hundreds - b'0') * 100
                    + u16::from(tens - b'0') * 10
                    + u16::from(ones - b'0');
                status::Code::from_u16(value).ok()
            }
            _ => None,
        }
    }

    pub(super) fn require<C: block::Initial>(&mut self) {
        let required = match self.kind() {
            block::Kind::Initial if C::REQUEST => [
                (Flag::Method, Fault::Method),
                (Flag::Path, Fault::Path),
                (Flag::ContentType, Fault::ContentType),
                (Flag::Te, Fault::Te),
            ]
            .as_slice(),
            block::Kind::Initial if self.is_non_ok() => {
                [(Flag::HttpStatus, Fault::HttpStatus)].as_slice()
            }
            block::Kind::Initial => [
                (Flag::HttpStatus, Fault::HttpStatus),
                (Flag::ContentType, Fault::ContentType),
            ]
            .as_slice(),
            block::Kind::Trailers => [].as_slice(),
            block::Kind::PushPromise => {
                self.fault(Fault::Metadata);
                [].as_slice()
            }
        };
        for &(flag, fault) in required {
            if !self.has_flag(flag) {
                self.fault(fault);
            }
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Span>() == 8);
    assert!(LEN == 25);
    assert!(align_of::<Header>() == 1);
    assert!(core::mem::size_of::<Option<crate::Code>>() == 1);
    assert!(core::mem::size_of::<Seal<'_>>() == 2 * size_of::<usize>());
};
