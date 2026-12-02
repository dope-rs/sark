use sark_http::{
    field::{
        Indexing, head,
        metadata::{block, map::record},
    },
    payload::response::status,
};

use crate::{
    details::Fault,
    protocol::{
        request::{self, timeout},
        section::{Seal, seal},
    },
};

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
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: Indexing,
    ) -> Result<Field, timeout::Error> {
        if self.has_fault() || (self.is_info() && !name.starts_with(b":")) {
            return Ok(Field::Ignore);
        }
        if C::REQUEST && self.kind() == block::Kind::Initial && name.is_equal(b"grpc-timeout") {
            if self.observe(seal::Flag::Timeout) == seal::Observation::Duplicate {
                return Err(timeout::Error::Duplicate);
            }
            self.set_timeout(timeout::Value::parse(value)?);
            return Ok(Field::Copy);
        }
        let field = self.classify::<C>(name, block::Name::from_span(name).head());
        self.validate::<C>(field, value, indexing);
        Ok(field)
    }

    fn classify<C: block::Initial>(&mut self, name: record::Span<'_>, known: head::Name) -> Field {
        let (field, flag) = match known {
            head::Name::Method => (Field::Method, Some(seal::Flag::Method)),
            head::Name::Scheme => (Field::Scheme, None),
            head::Name::Path => (Field::Path, Some(seal::Flag::Path)),
            head::Name::Authority => (Field::Authority, Some(seal::Flag::Authority)),
            head::Name::Status => (Field::HttpStatus, Some(seal::Flag::HttpStatus)),
            head::Name::Te => (Field::Te, Some(seal::Flag::Te)),
            head::Name::Regular if name.is_equal(b"content-type") => {
                (Field::ContentType, Some(seal::Flag::ContentType))
            }
            head::Name::Regular if name.is_equal(b"grpc-encoding") => {
                (Field::Encoding, Some(seal::Flag::Encoding))
            }
            head::Name::Regular if name.is_equal(b"grpc-status") => {
                (Field::GrpcStatus, Some(seal::Flag::GrpcStatus))
            }
            head::Name::Regular if name.is_equal(b"grpc-message") => {
                (Field::Message, Some(seal::Flag::Message))
            }
            head::Name::Regular if name.is_equal(b"grpc-status-details-bin") => {
                (Field::Details, Some(seal::Flag::Details))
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
        if flag.is_some_and(|flag| self.observe(flag) == seal::Observation::Duplicate) {
            self.fault(match field {
                Field::GrpcStatus => Fault::DuplicateStatus,
                _ => Fault::Duplicate,
            });
            Field::Ignore
        } else {
            field
        }
    }

    fn validate<C: block::Initial>(
        &mut self,
        field: Field,
        value: record::Span<'_>,
        indexing: Indexing,
    ) {
        let valid = match field {
            Field::Method => value.is_equal(b"POST"),
            Field::Scheme => value.is_equal(b"http") || value.is_equal(b"https"),
            Field::Path => request::is_path(value.iter()),
            Field::HttpStatus => match Self::http_status(value) {
                Some(status) => {
                    self.set_http(status);
                    true
                }
                None => false,
            },
            Field::ContentType => {
                let grpc =
                    value.is_equal(b"application/grpc") || value.starts_with(b"application/grpc+");
                if grpc {
                    self.observe(seal::Flag::GrpcContentType);
                }
                grpc || self.is_non_ok()
            }
            Field::Te => value.is_equal(b"trailers"),
            // Valid retains this admission; messages only need to admit flag zero.
            Field::Encoding => value.is_equal(b"identity"),
            Field::GrpcStatus => match crate::Code::parse_span(value) {
                Some(code) => {
                    self.set_code(code, indexing);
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
                (seal::Flag::Method, Fault::Method),
                (seal::Flag::Path, Fault::Path),
                (seal::Flag::ContentType, Fault::ContentType),
                (seal::Flag::Te, Fault::Te),
            ]
            .as_slice(),
            block::Kind::Initial if self.is_non_ok() => {
                [(seal::Flag::HttpStatus, Fault::HttpStatus)].as_slice()
            }
            block::Kind::Initial => [
                (seal::Flag::HttpStatus, Fault::HttpStatus),
                (seal::Flag::ContentType, Fault::ContentType),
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
