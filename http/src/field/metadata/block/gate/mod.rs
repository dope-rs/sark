pub(super) mod initial;
mod method;
mod names;
mod sealed;

use core::{iter, marker::PhantomData, num::NonZero};

use crate::{
    field::{
        Error,
        head::Name,
        metadata::{
            block::{
                Connect, Framing, Initial, Kind, Plan, Response, Validation, Version,
                table::Token,
            },
            map::record::Span,
        },
    },
    method::Known,
    uri::{Origin, Scheme, path},
};

use method::Method;
use names::{AUTHORITY, METHOD, Names, PATH, PROTOCOL, SCHEME};
pub(super) use sealed::Sealed;

const EXTENDED_ENABLED: u8 = 1;
const PATH_ASTERISK: u8 = 1 << 1;
const REQUIRE_AUTHORITY: u8 = 1 << 2;
const AUTHORITY_PORT: u8 = 1 << 3;
const CONTENT_LENGTH: u8 = 1 << 4;

/// Field-order-independent compressed-head admission with exact framing values.
pub struct Gate<C: Initial = Plan> {
    pub(in crate::field::metadata) names: Names,
    length: u64,
    status: Option<NonZero<u16>>,
    kind: Kind,
    flags: u8,
    method: Method,
    scheme: Scheme,
    control: PhantomData<C>,
}

impl<C: Initial> Gate<C> {
    pub const fn new(kind: Kind, connect: Connect, version: Version) -> Self {
        let flags = match connect {
            Connect::Disabled => 0,
            Connect::Enabled => EXTENDED_ENABLED,
        } | match version {
            Version::Two => 0,
            Version::Three => REQUIRE_AUTHORITY,
        };
        Self {
            names: Names::EMPTY,
            length: 0,
            status: None,
            kind,
            flags,
            method: Method::Other,
            scheme: Scheme::None,
            control: PhantomData,
        }
    }

    pub const fn kind(&self) -> Kind {
        self.kind
    }

    pub(crate) fn is_request(&self) -> bool {
        C::REQUEST && self.kind == Kind::Initial
    }

    pub const fn validation(&self) -> Validation {
        self.names.check
    }

    pub const fn scheme(&self) -> Scheme {
        self.scheme
    }

    pub(crate) const fn framing(&self) -> Framing {
        let method = if self.names.seen & METHOD != 0 {
            Some(self.method.response())
        } else {
            None
        };
        Framing {
            length: self.length,
            status: self.status,
            method,
            present: self.flags & CONTENT_LENGTH != 0,
        }
    }

    pub fn reject(&mut self) {
        if self.names.check == Validation::Valid {
            self.names.check = Validation::Malformed;
        }
    }

    pub fn reject_push(&mut self) {
        if self.names.check == Validation::Valid {
            self.names.check = Validation::RejectPush;
        }
    }

    pub(in crate::field::metadata) fn next_name(&self, name: Name) -> Names {
        self.names.with::<C>(self.kind, name)
    }

    pub fn accept_name(&mut self, name: Name) -> Validation {
        self.names = self.next_name(name);
        self.names.check
    }

    pub fn accept_value(&mut self, name: Name, value: Span<'_>) -> Validation {
        if self.names.check != Validation::Valid {
            return self.names.check;
        }
        self.admit(name, value, Token::Plain)
    }

    pub(in crate::field::metadata) fn admit(
        &mut self,
        name: Name,
        value: Span<'_>,
        token: Token,
    ) -> Validation {
        match name {
            Name::Method => match token {
                Token::Method(key) => {
                    self.method = match key {
                        Known::Get => Method::Other,
                        Known::Head => Method::Head,
                        _ if self.kind == Kind::PushPromise => return Validation::RejectPush,
                        Known::Options => Method::Options,
                        Known::Connect => Method::Connect,
                        Known::Post | Known::Put | Known::Patch | Known::Delete => Method::Other,
                    };
                }
                _ => match Method::parse(value, self.kind == Kind::PushPromise) {
                    Ok(method) => self.method = method,
                    Err(check) => self.names.check = check,
                },
            },
            Name::Status => match status(value) {
                Some(code) => self.status = Some(code),
                None => self.names.check = Validation::Malformed,
            },
            Name::ContentLength => {
                if let Err(check) = self.check_length(value) {
                    self.names.check = check;
                }
            }
            Name::Scheme => match token {
                Token::Http => self.scheme = Scheme::Http,
                Token::Https => self.scheme = Scheme::Https,
                _ => match Scheme::parse_span(value) {
                    Ok(scheme) => self.scheme = scheme,
                    Err(_) => self.names.check = Validation::Malformed,
                },
            },
            Name::Path => {
                self.accept_path(value);
            }
            Name::Authority => {
                self.authority(value, &mut None);
            }
            Name::Host if Origin::parse(value, &mut None).is_err() => {
                self.names.check = Validation::Malformed
            }
            Name::Protocol
                if value.is_empty() || !value.iter().copied().all(Error::is_name_byte) =>
            {
                self.names.check = Validation::Malformed;
            }
            _ => {}
        }
        self.names.check
    }

    pub(in crate::field::metadata) fn authority(
        &mut self,
        value: Span<'_>,
        output: &mut Option<Origin>,
    ) {
        match Origin::parse(value, output) {
            Ok(origin) => {
                self.flags = (self.flags & !AUTHORITY_PORT)
                    | (u8::from(origin.has_port(value.len())) * AUTHORITY_PORT);
            }
            Err(_) => {
                self.names.check = if self.kind == Kind::PushPromise {
                    Validation::RejectPush
                } else {
                    Validation::Malformed
                };
            }
        }
    }

    pub(in crate::field::metadata) fn accept_path(&mut self, value: Span<'_>) -> Option<usize> {
        if value.is_equal(b"*") {
            self.flags |= PATH_ASTERISK;
            return Some(1);
        }
        if value.get(0) == Some(b'/')
            && let Ok(plan) = path::complete_span(value)
        {
            return Some(plan.path_end());
        }
        self.reject();
        None
    }

    fn section(&self) -> Option<Validation> {
        if self.names.check != Validation::Valid {
            return Some(self.names.check);
        }
        if self.flags & CONTENT_LENGTH != 0 && self.status.is_some_and(|code| code.get() < 200)
            || self.flags & PATH_ASTERISK != 0 && self.method != Method::Options
        {
            return Some(Validation::Malformed);
        }
        match self.kind {
            Kind::Initial => None,
            Kind::Trailers => Some(Validation::Valid),
            Kind::PushPromise => {
                let seen = self.names.seen;
                let out = if seen & (METHOD | SCHEME | PATH) != METHOD | SCHEME | PATH {
                    Validation::Malformed
                } else if seen & (AUTHORITY | PROTOCOL) != AUTHORITY {
                    Validation::RejectPush
                } else {
                    Validation::Valid
                };
                Some(out)
            }
        }
    }

    fn check_length(&mut self, value: Span<'_>) -> Result<(), Validation> {
        let invalid = if self.kind == Kind::PushPromise {
            Validation::RejectPush
        } else {
            Validation::Malformed
        };
        let mut length = 0u64;
        let mut digits = false;
        let mut trailing = false;
        for byte in value.iter().copied().chain(iter::once(b',')) {
            match byte {
                b'0'..=b'9' if !trailing => {
                    length = length
                        .checked_mul(10)
                        .and_then(|length| length.checked_add(u64::from(byte - b'0')))
                        .ok_or(invalid)?;
                    digits = true;
                }
                b' ' | b'\t' => trailing = digits,
                b',' if digits => {
                    if self.flags & CONTENT_LENGTH != 0 && self.length != length {
                        return Err(invalid);
                    }
                    self.flags |= CONTENT_LENGTH;
                    self.length = length;
                    length = 0;
                    digits = false;
                    trailing = false;
                }
                _ => return Err(invalid),
            }
        }
        Ok(())
    }
}

fn status(value: Span<'_>) -> Option<NonZero<u16>> {
    let mut bytes = value.iter().copied();
    match (bytes.next(), bytes.next(), bytes.next(), bytes.next()) {
        (Some(b'1'), Some(b'0'), Some(b'1'), None) => None,
        (Some(a @ b'1'..=b'5'), Some(b @ b'0'..=b'9'), Some(c @ b'0'..=b'9'), None) => {
            NonZero::new(u16::from(a - b'0') * 100 + u16::from(b - b'0') * 10 + u16::from(c - b'0'))
        }
        _ => None,
    }
}

const _: () = {
    assert!(size_of::<Gate<Plan>>() == 16);
    assert!(size_of::<Gate<Response>>() == 16);
};
