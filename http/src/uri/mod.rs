mod error;
mod host;
mod name;
mod parser;
pub mod path;
mod scheme;
pub mod target;

use core::net;

pub use error::Error;
pub use host::Host;
pub use scheme::Scheme;

use crate::field::{metadata::map::record, scan};

/// An admitted decimal port outside the transport's `u16` domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PortError;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Authority<'a> {
    host: &'a [u8],
    port: Option<&'a [u8]>,
}

impl<'a> Authority<'a> {
    pub(crate) const fn new(host: &'a [u8], port: Option<&'a [u8]>) -> Self {
        Self { host, port }
    }

    pub fn parse(value: &'a [u8]) -> Result<Self, Error> {
        let (host, port) = parts(value, host_end(value)?)?;
        Ok(Self { host, port })
    }

    /// Validates the authority and reports whether it includes a nonempty port.
    pub(crate) fn check(value: &[u8]) -> Result<bool, Error> {
        Ok(value.len() - host_end(value)? > 1)
    }

    pub fn is_same(self, other: Self, scheme: Scheme) -> bool {
        let left = self.spanned();
        let right = other.spanned();
        left.is_same(&right, &left.borrowed(), &right.borrowed(), scheme)
    }

    fn spanned(self) -> Parsed<'a> {
        Parsed {
            host: record::Span::from_slice(self.host),
            port: self.port.map(record::Span::from_slice),
        }
    }

    pub const fn host(self) -> &'a [u8] {
        self.host
    }

    pub const fn port(self) -> Option<&'a [u8]> {
        self.port
    }

    /// Converts an admitted decimal port without repeating its syntax check.
    pub fn try_port_u16(self) -> Result<Option<u16>, PortError> {
        let Some(port) = self.port.filter(|port| !port.is_empty()) else {
            return Ok(None);
        };
        let mut value = 0u16;
        for byte in port {
            value = value
                .checked_mul(10)
                .and_then(|value| value.checked_add(u16::from(*byte - b'0')))
                .ok_or(PortError)?;
        }
        Ok(Some(value))
    }

    pub fn parse_ip(value: &[u8]) -> Result<net::IpAddr, Host> {
        if let Some(value) = value.strip_prefix(b"[") {
            let Some(value) = value.strip_suffix(b"]") else {
                return Err(Host::Invalid);
            };
            let value = record::Span::from_slice(value);
            if is_future_span(value) {
                return Err(Host::Future);
            }
            return parser::Parser::new(value)
                .v6()
                .map(net::IpAddr::V6)
                .ok_or(Host::Invalid);
        }
        let span = record::Span::from_slice(value);
        if let Some(ip) = parser::Parser::new(span).v4().map(net::IpAddr::V4) {
            return Ok(ip);
        }
        if let Some(ip) = parser::Parser::new(span).v6().map(net::IpAddr::V6) {
            return Ok(ip);
        }
        let end = value.after::<{ scan::REGISTERED }>();
        let (name, _) = escaped::<false, _>((end, end));
        if !value.is_empty() && name.is_empty() {
            Err(Host::Name)
        } else {
            Err(Host::Invalid)
        }
    }
}

struct Parsed<'a> {
    host: record::Span<'a>,
    port: Option<record::Span<'a>>,
}

impl Parsed<'_> {
    fn borrowed(&self) -> name::Kind<()> {
        if self.host.get(0) != Some(b'[') {
            name::Kind::Registered
        } else if matches!(self.host.get(1), Some(b'V' | b'v')) {
            name::Kind::Future
        } else {
            name::Kind::V6(())
        }
    }

    fn is_same(
        &self,
        other: &Parsed<'_>,
        left: &name::Kind<impl name::Address>,
        right: &name::Kind<impl name::Address>,
        scheme: Scheme,
    ) -> bool {
        left.matches(self.host, right, other.host)
            && port(self.port, scheme) == port(other.port, scheme)
    }
}

/// Borrowed URI bytes: one contiguous slice or one two-segment record
/// span, whose geometry [`Source::sub`] proves once for every later use.
pub(crate) trait Source<'a>: Copy {
    fn span(self) -> record::Span<'a>;

    /// The bytes in `start..end`, or `None` when that range is not inside `self`.
    fn sub(self, start: usize, end: usize) -> Option<Self>;

    fn after<const CLASS: u8>(self) -> Self;

    fn name_port(self, started: bool) -> (Self, Self) {
        let name = self.after::<{ scan::REGISTERED }>();
        if (started || name.len() != self.len())
            && name.get(0) == Some(b':')
            && let Some(port) = name.sub(1, name.len())
        {
            (name, port.after::<{ scan::DIGITS }>())
        } else {
            (name, name)
        }
    }

    fn len(self) -> usize {
        self.span().len()
    }

    fn get(self, index: usize) -> Option<u8> {
        self.span().get(index)
    }
}

impl<'a> Source<'a> for &'a [u8] {
    fn span(self) -> record::Span<'a> {
        record::Span::from_slice(self)
    }

    fn sub(self, start: usize, end: usize) -> Option<Self> {
        self.get(start..end)
    }

    fn after<const CLASS: u8>(self) -> Self {
        scan::after::<CLASS>(self)
    }

    fn name_port(self, started: bool) -> (Self, Self) {
        scan::colon::<{ scan::REGISTERED }, { scan::DIGITS }>(self, started)
    }
}

impl<'a> Source<'a> for record::Span<'a> {
    fn span(self) -> record::Span<'a> {
        self
    }

    fn sub(self, start: usize, end: usize) -> Option<Self> {
        record::Span::slice(self, start..end)
    }

    fn after<const CLASS: u8>(self) -> Self {
        let (first, second) = self.parts();
        match scan::after::<CLASS>(first) {
            [] => Self::from_slice(scan::after::<CLASS>(second)),
            rest => Self::new(rest, second),
        }
    }
}

fn parts<'a, S: Source<'a>>(value: S, end: usize) -> Result<(S, Option<S>), Error> {
    let len = value.len();
    if end == len {
        return Ok((value, None));
    }
    let port = value.sub(end + 1, len).ok_or(Error::InvalidPort)?;
    Ok((value.sub(0, end).ok_or(Error::InvalidHost)?, Some(port)))
}

fn host_end<'a>(value: impl Source<'a>) -> Result<usize, Error> {
    Ok(Origin::parse(value, &mut None)?.end)
}

pub(crate) struct Origin {
    end: usize,
    host: name::Kind<net::Ipv6Addr>,
}

impl Origin {
    pub(crate) fn has_port(&self, len: usize) -> bool {
        len - self.end > 1
    }

    pub(crate) fn matches(
        &self,
        saved: &[u8],
        incoming: &Self,
        value: record::Span<'_>,
        scheme: Scheme,
    ) -> bool {
        let Ok(left) = self.spanned(record::Span::from_slice(saved)) else {
            return false;
        };
        incoming
            .spanned(value)
            .is_ok_and(|right| left.is_same(&right, &self.host, &incoming.host, scheme))
    }

    fn spanned<'a>(&self, value: record::Span<'a>) -> Result<Parsed<'a>, Error> {
        let (host, port) = parts(value, self.end)?;
        Ok(Parsed { host, port })
    }

    pub(crate) fn parse<'a>(
        value: impl Source<'a>,
        output: &mut Option<Self>,
    ) -> Result<&Self, Error> {
        let span = value.span();
        if span.is_empty() {
            return Err(Error::Empty);
        }
        if value.get(0) == Some(b'[') {
            let mut rest = span.iter();
            let close = rest
                .position(|&byte| byte == b']')
                .filter(|close| *close > 1)
                .ok_or(Error::InvalidHost)?;
            let ip = value.sub(1, close).ok_or(Error::InvalidHost)?.span();
            let host = if is_future_span(ip) {
                name::Kind::Future
            } else {
                name::Kind::V6(parser::Parser::new(ip).v6().ok_or(Error::InvalidHost)?)
            };
            if let Some(&byte) = rest.next()
                && (byte != b':' || !rest.all(u8::is_ascii_digit))
            {
                return Err(Error::InvalidPort);
            }
            Ok(output.insert(Self {
                end: close + 1,
                host,
            }))
        } else {
            let (name, rest) = escaped::<true, _>(value.name_port(false));
            if !rest.span().is_empty() {
                return Err(registered_error(
                    name.len() != rest.len(),
                    rest.span().iter().copied(),
                ));
            }
            Ok(output.insert(Self {
                end: span.len() - name.len(),
                host: name::Kind::Registered,
            }))
        }
    }
}

fn port(port: Option<record::Span<'_>>, scheme: Scheme) -> Option<record::Span<'_>> {
    let port = port.filter(|port| !port.is_empty())?;
    let first = port.iter().position(|byte| *byte != b'0');
    let start = match first {
        Some(index) => index,
        None => port.len() - 1,
    };
    let port = port.slice(start..port.len())?;
    if (scheme == Scheme::Http && port.is_equal(b"80"))
        || (scheme == Scheme::Https && port.is_equal(b"443"))
    {
        None
    } else {
        Some(port)
    }
}

pub(crate) fn escaped<'a, const WITH_PORT: bool, S: Source<'a>>(
    (mut name, mut end): (S, S),
) -> (S, S) {
    while name.get(0) == Some(b'%')
        && name.get(1).is_some_and(|b| b.is_ascii_hexdigit())
        && name.get(2).is_some_and(|b| b.is_ascii_hexdigit())
        && let Some(next) = name.sub(3, name.len())
    {
        (name, end) = if WITH_PORT {
            next.name_port(true)
        } else {
            let tail = next.after::<{ scan::REGISTERED }>();
            (tail, tail)
        };
    }
    (name, end)
}

pub(crate) fn registered_error(port: bool, mut tail: impl Iterator<Item = u8>) -> Error {
    if !port || tail.any(|byte| byte == b':') {
        Error::InvalidHost
    } else {
        Error::InvalidPort
    }
}

pub(crate) const fn is_reg_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        | (byte.wrapping_sub(b'&') <= b'.' - b'&')
        | matches!(byte, b'!' | b'$' | b';' | b'=' | b'_' | b'~')
}

fn is_future_byte(byte: u8) -> bool {
    is_reg_byte(byte) || byte == b':'
}

fn is_future_span(value: record::Span<'_>) -> bool {
    let mut bytes = value.iter().copied();
    if !matches!(bytes.next(), Some(b'v' | b'V'))
        || !bytes.next().is_some_and(|byte| byte.is_ascii_hexdigit())
    {
        return false;
    }
    while let Some(byte) = bytes.next() {
        if !byte.is_ascii_hexdigit() {
            return byte == b'.'
                && bytes.next().is_some_and(is_future_byte)
                && bytes.all(is_future_byte);
        }
    }
    false
}
