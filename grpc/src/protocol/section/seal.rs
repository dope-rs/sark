use sark_core::http::{
    field::{
        head,
        metadata::{block, map::record},
    },
    payload::response::status,
};

use crate::{
    details::Fault,
    protocol::{
        request::{self, timeout},
        section::{Failure, GRPC_MEDIA_TYPE, PREFIX},
    },
};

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

#[derive(Default)]
pub(in crate::protocol) struct Header {
    pub(in crate::protocol) grpc: bool,
    pub(in crate::protocol) code: Option<crate::Code>,
    pub(in crate::protocol) http: status::Code,
    flags: u16,
}

impl Header {
    pub(in crate::protocol) fn has_status(&self) -> bool {
        self.flags & (Flag::GrpcStatus as u16 | Flag::Message as u16 | Flag::Details as u16) != 0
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

pub(super) struct Seal {
    header: Header,
    kind: block::Kind,
    fault: Fault,
}

impl Seal {
    pub(super) fn new(kind: block::Kind) -> Self {
        Self {
            header: Header::default(),
            kind,
            fault: Fault::None,
        }
    }

    pub(super) fn observe(&mut self, flag: Flag) -> Observation {
        let bit = flag as u16;
        let outcome = if self.header.flags & bit == 0 {
            Observation::First
        } else {
            Observation::Duplicate
        };
        self.header.flags |= bit;
        outcome
    }

    pub(super) fn fault(&mut self, fault: Fault) {
        if self.fault == Fault::None {
            self.fault = fault;
        }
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

impl Seal {
    pub(super) fn field<C: block::Initial>(
        &mut self,
        extra: &mut [u8; 9],
        name: record::Span<'_>,
        value: &[u8],
    ) -> Result<Field, timeout::Error> {
        if self.fault != Fault::None
            || (!C::REQUEST && self.header.http.is_info() && !name.starts_with(b":"))
        {
            return Ok(Field::Ignore);
        }
        if C::REQUEST && self.kind == block::Kind::Initial && name.is_equal(b"grpc-timeout") {
            if self.observe(Flag::Timeout) == Observation::Duplicate {
                return Err(timeout::Error::Duplicate);
            }
            timeout::parse(value, extra)?;
            return Ok(Field::Copy);
        }
        let field = self.classify::<C>(name, block::Name::from_span(name).head());
        Ok(self.validate::<C>(field, value))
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
                C::REQUEST && self.kind == block::Kind::Initial
            }
            Field::HttpStatus => !C::REQUEST && self.kind == block::Kind::Initial,
            Field::ContentType | Field::Encoding => self.kind == block::Kind::Initial,
            Field::GrpcStatus | Field::Message | Field::Details => {
                !C::REQUEST && matches!(self.kind, block::Kind::Initial | block::Kind::Trailers)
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

    fn validate<C: block::Initial>(&mut self, field: Field, value: &[u8]) -> Field {
        let fault = match field {
            Field::Method if value != b"POST" => Fault::Method,
            Field::Scheme if !matches!(value, b"http" | b"https") => Fault::Metadata,
            Field::Path if !request::is_path(value.iter()) => Fault::Path,
            Field::HttpStatus => match Self::http_status(value) {
                Some(status) => {
                    self.header.http = status;
                    return field;
                }
                None => Fault::HttpStatus,
            },
            Field::ContentType => {
                self.header.grpc = record::Span::from_slice(value).is_media(GRPC_MEDIA_TYPE);
                if self.header.grpc || (!C::REQUEST && self.header.http != status::Code::OK) {
                    return field;
                }
                Fault::ContentType
            }
            Field::Te if value != b"trailers" => Fault::Te,
            Field::Encoding if value != b"identity" => {
                if C::REQUEST {
                    Fault::RequestEncoding
                } else {
                    Fault::ResponseEncoding
                }
            }
            Field::GrpcStatus => {
                self.header.code = crate::Code::parse(value);
                if self.header.code.is_some() {
                    return field;
                }
                Fault::GrpcStatus
            }
            _ => return field,
        };
        self.fault(fault);
        Field::Ignore
    }

    fn http_status(value: &[u8]) -> Option<status::Code> {
        match *value {
            [
                hundreds @ b'0'..=b'9',
                tens @ b'0'..=b'9',
                ones @ b'0'..=b'9',
            ] => {
                let value = u16::from(hundreds - b'0') * 100
                    + u16::from(tens - b'0') * 10
                    + u16::from(ones - b'0');
                status::Code::from_u16(value).ok()
            }
            _ => None,
        }
    }

    pub(super) fn finish<C: block::Initial>(mut self) -> Result<Header, Error> {
        let required = match self.kind {
            block::Kind::Initial if C::REQUEST => [
                (Flag::Method, Fault::Method),
                (Flag::Path, Fault::Path),
                (Flag::ContentType, Fault::ContentType),
                (Flag::Te, Fault::Te),
            ]
            .as_slice(),
            block::Kind::Initial if self.header.http != status::Code::OK => {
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
            if self.header.flags & flag as u16 == 0 {
                self.fault(fault);
            }
        }
        match self.fault {
            Fault::None => Ok(self.header),
            fault => Err(Error::Stored(fault)),
        }
    }
}

const _: () = {
    assert!(PREFIX == 25);
    assert!(core::mem::size_of::<Option<crate::Code>>() == 1);
    assert!(core::mem::size_of::<Seal>() == size_of::<usize>());
};
