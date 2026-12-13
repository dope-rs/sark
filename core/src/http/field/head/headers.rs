//! Parsing and state updates for HTTP headers with protocol-level semantics.

use core::{mem, num::NonZero};

use crate::http::{
    field::{
        self,
        head::{Error, Flags, known},
        scan::{Bytes, Outcome},
        text::{Ascii, IntError},
        trim_ows_end, trim_ows_start,
    },
    h1::{
        field::{Connection, Transfer},
        head::{line::Version, request},
        target,
    },
    uri,
};
use crate::request::span::Span;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Known {
    AcceptEncoding,
    ContentLength,
    TransferEncoding,
    Expect,
    Host,
    Connection,
    Upgrade,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    tail: usize,
    start: usize,
    end: usize,
}

impl Bounds {
    pub(in crate::http) const fn new(tail: usize, start: usize, end: usize) -> Self {
        Self { tail, start, end }
    }

    pub(in crate::http) fn host(raw: &[u8]) -> Result<Option<Self>, Error> {
        let (start, rest) = match raw {
            [b' ', rest @ ..] => (1, rest),
            _ => (0, raw),
        };
        let (_, tail) = uri::Source::name_port(rest, false);
        if tail.starts_with(b"\r\n") {
            let end = raw.len() - tail.len();
            return Ok(Some(Self::new(end, start, end)));
        }
        let Some((bounds, value)) = Self::trim(raw)? else {
            return Ok(None);
        };
        target::Host::from_trimmed(value)
            .map_err(target::HostError::Authority)
            .map_err(Error::Host)?;
        Ok(Some(bounds))
    }

    fn literal<const TEXT: u128>(raw: &[u8]) -> Option<Self> {
        let start = usize::from(raw.first() == Some(&b' '));
        let len = width(TEXT);
        let end = start + len - 2;
        (matched::<TEXT, 0, 8>(&raw[start..]) == len).then_some(Self::new(end, start, end))
    }

    pub(super) fn trim(raw: &[u8]) -> Result<Option<(Self, &[u8])>, Error> {
        let rest = trim_ows_start(raw);
        let start = raw.len() - rest.len();
        let text = match Bytes::new(rest).line() {
            Outcome::Found(text) => text,
            Outcome::Partial => return Ok(None),
            Outcome::Invalid { .. } => return Err(Error::Value),
        };
        let value = trim_ows_end(text);
        Ok(Some((
            Self::new(start + text.len(), start, start + value.len()),
            value,
        )))
    }

    pub(in crate::http) fn span(self, base: usize) -> Span {
        Span::from_start((self.end - self.start) as u32)
            .shifted_to(NonZero::<u32>::MIN.saturating_add((base + self.start) as u32))
    }

    pub const fn tail(self) -> usize {
        self.tail
    }

    pub const fn start(self) -> usize {
        self.start
    }

    pub const fn end(self) -> usize {
        self.end
    }
}

const _: () = {
    assert!(mem::size_of::<Bounds>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Bounds>>() == 4 * mem::size_of::<usize>());
    assert!(!mem::needs_drop::<Bounds>());
};

fn parse_connection(raw: &[u8]) -> Result<Connection, Error> {
    Connection::default()
        .try_push(raw)
        .map_err(Error::Connection)
}

const fn packed(text: &str, start: usize) -> u128 {
    let bytes = text.as_bytes();
    let mut word = 0;
    let mut index = start;
    while index < bytes.len() {
        word |= (bytes[index] as u128) << ((index - start) * 8);
        index += 1;
    }
    word
}

const fn name_tail(name: &str) -> u128 {
    packed(name, 4) | ((b':' as u128) << ((name.len() - 4) * 8))
}

const fn width(word: u128) -> usize {
    16 - word.leading_zeros() as usize / 8
}

fn word_prefix<const WORD: u128, const START: usize, const MAX: usize>(word: u64) -> usize {
    let text = (WORD >> (START * 8)) as u64;
    let len = (width(WORD) - START).min(MAX);
    let fold = (text >> 1) & 0x2020_2020_2020_2020;
    let mask = u64::MAX >> ((8 - len) * 8);
    let diff = ((word | fold) ^ text) & mask;
    if diff == 0 {
        len
    } else {
        (diff.trailing_zeros() / 8) as usize
    }
}

fn matched<const WORD: u128, const START: usize, const NEXT: usize>(raw: &[u8]) -> usize {
    fn prefix<const WORD: u128, const START: usize>(raw: &[u8]) -> usize {
        if let Some(bytes) = raw.first_chunk::<8>() {
            return word_prefix::<WORD, START, 8>(u64::from_le_bytes(*bytes));
        }
        let text = (WORD >> (START * 8)) as u64;
        raw.iter()
            .zip(text.to_le_bytes())
            .take(width(WORD) - START)
            .take_while(|(byte, expected)| byte.to_ascii_lowercase() == *expected)
            .count()
    }
    let n = prefix::<WORD, START>(raw);
    if n == 8 && width(WORD) > NEXT {
        n + prefix::<WORD, NEXT>(&raw[8..])
    } else {
        n
    }
}

const fn lead(name: &str) -> u32 {
    let bytes = name.as_bytes();
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

impl Known {
    pub fn from_name(name: &[u8]) -> Option<Self> {
        let (field, end) = Self::keyword::<false>(name);
        if usize::from(end) == name.len() {
            field
        } else {
            None
        }
    }

    pub(in crate::http) const fn is_host(word: u64) -> bool {
        ((word & 0xff_ffff_ffff) | 0x2020_2020) == u64::from_le_bytes(*b"host:\0\0\0")
    }

    fn word(raw: &[u8]) -> Option<u32> {
        raw.first_chunk().copied().map(u32::from_le_bytes)
    }

    /// Returns the bytes after a recognized colon or after the proved name prefix.
    pub fn from_prefix(raw: &[u8]) -> (Option<Self>, &[u8]) {
        let (field, end) = Self::keyword::<true>(raw);
        (field, &raw[usize::from(end)..])
    }

    pub(in crate::http) fn probe<const WIRE: bool>(
        raw: &[u8],
        probe: Option<u64>,
    ) -> (Option<Self>, u8) {
        let Some(word) = probe.map(|word| word as u32).or_else(|| Self::word(raw)) else {
            return (None, 0);
        };
        let word = word | 0x2020_2020;
        let suffix = &raw[4..];
        let upper = probe.map(|word| word >> 32);
        match word as u8 {
            b'h' if word == lead(known::HOST) => {
                Self::Host.suffix::<{ name_tail(known::HOST) }, WIRE>(suffix, upper)
            }
            b'c' if word == lead(known::CONNECTION) => {
                Self::Connection.suffix::<{ name_tail(known::CONNECTION) }, WIRE>(suffix, upper)
            }
            b'c' if word == lead(known::CONTENT_LENGTH) => {
                Self::ContentLength
                    .suffix::<{ name_tail(known::CONTENT_LENGTH) }, WIRE>(suffix, upper)
            }
            b't' if word == lead(known::TRANSFER_ENCODING) => {
                Self::TransferEncoding
                    .suffix::<{ name_tail(known::TRANSFER_ENCODING) }, WIRE>(suffix, upper)
            }
            b'a' if word == lead(known::ACCEPT_ENCODING) => {
                Self::AcceptEncoding
                    .suffix::<{ name_tail(known::ACCEPT_ENCODING) }, WIRE>(suffix, upper)
            }
            b'e' if word == lead(known::EXPECT) => {
                Self::Expect.suffix::<{ name_tail(known::EXPECT) }, WIRE>(suffix, upper)
            }
            b'u' if word == lead(known::UPGRADE) => {
                Self::Upgrade.suffix::<{ name_tail(known::UPGRADE) }, WIRE>(suffix, upper)
            }
            _ => {
                let outside =
                    word | word.wrapping_sub(0x6161_6161) | word.wrapping_add(0x0505_0505);
                (None, if outside & 0x8080_8080 == 0 { 4 } else { 0 })
            }
        }
    }

    fn keyword<const WIRE: bool>(raw: &[u8]) -> (Option<Self>, u8) {
        Self::probe::<WIRE>(raw, raw.first_chunk().copied().map(u64::from_le_bytes))
    }

    fn suffix<const WORD: u128, const WIRE: bool>(
        self,
        raw: &[u8],
        upper: Option<u64>,
    ) -> (Option<Self>, u8) {
        let n = match upper {
            Some(word) => {
                let n = word_prefix::<WORD, 0, 4>(word);
                if n == 4 && width(WORD) > 4 {
                    n + matched::<WORD, 4, 12>(&raw[4..])
                } else {
                    n
                }
            }
            None => matched::<WORD, 0, 8>(raw),
        };
        let full = width(WORD) - usize::from(!WIRE);
        ((n == full).then_some(self), 4 + n as u8)
    }

    pub fn apply(
        self,
        scan: &mut request::Fields,
        flags: &mut Flags,
        value: &[u8],
        version: Version,
    ) -> Result<(), Error> {
        match self {
            Self::AcceptEncoding => flags.try_apply(&mut scan.message, value),
            Self::ContentLength => {
                let len = Ascii::new(field::Error::trim_ows(value))
                    .parse_usize()
                    .map_err(Error::ContentLength)?;
                scan.message = scan.message.try_length(len).map_err(Error::Message)?;
                Ok(())
            }
            Self::TransferEncoding => {
                let parsed = Transfer::default()
                    .parse(value)
                    .map_err(Error::TransferEncoding)?;
                scan.message = scan.message.try_append(parsed).map_err(Error::Message)?;
                Ok(())
            }
            Self::Expect => {
                scan.message = scan.message.with_expect(value);
                Ok(())
            }
            Self::Host => scan
                .routing
                .host
                .record_value(value, None)
                .map_err(Error::Host),
            Self::Connection => {
                let value = parse_connection(value)?;
                scan.routing.connection.append(value);
                Ok(())
            }
            Self::Upgrade => {
                scan.routing = scan
                    .routing
                    .try_upgrade(value, version)
                    .map_err(Error::Upgrade)?;
                Ok(())
            }
        }
    }

    pub fn scan_line(
        self,
        scan: &mut request::Fields,
        flags: &mut Flags,
        raw: &[u8],
        version: Version,
    ) -> Result<Option<Bounds>, Error> {
        match self {
            Self::AcceptEncoding => Ok(super::Qualities::line::<0>(&mut scan.message, flags, raw)?
                .map(|(bounds, [])| bounds)),
            Self::Upgrade => {
                let Some((bounds, value)) = Bounds::trim(raw)? else {
                    return Ok(None);
                };
                scan.routing = scan
                    .routing
                    .try_upgrade(value, version)
                    .map_err(Error::Upgrade)?;
                Ok(Some(bounds))
            }
            Self::ContentLength => {
                let rest = trim_ows_start(raw);
                if rest.is_empty() {
                    return Ok(None);
                }
                let start = raw.len() - rest.len();
                let (value, suffix) = Ascii::new(rest).prefix().map_err(Error::ContentLength)?;
                let end = raw.len() - suffix.len();
                let tail = trim_ows_start(suffix);
                match tail {
                    [b'\r', b'\n', ..] => {
                        scan.message = scan.message.try_length(value).map_err(Error::Message)?;
                        Ok(Some(Bounds::new(raw.len() - tail.len(), start, end)))
                    }
                    [] | [b'\r'] => Ok(None),
                    _ => Err(Error::ContentLength(IntError::InvalidByte)),
                }
            }
            Self::TransferEncoding => {
                let (bounds, message) = match Bounds::literal::<{ packed("chunked\r\n", 0) }>(raw) {
                    Some(bounds) => (bounds, scan.message.try_append(Transfer::CHUNKED)),
                    None => {
                        let Some((bounds, value)) = Bounds::trim(raw)? else {
                            return Ok(None);
                        };
                        (bounds, scan.message.try_coding(value))
                    }
                };
                scan.message = message.map_err(Error::Message)?;
                Ok(Some(bounds))
            }
            Self::Expect => expect_line(scan, raw),
            Self::Host => {
                let bounds = Bounds::host(raw)?;
                if let Some(bounds) = bounds {
                    scan.routing
                        .host
                        .record(bounds.start == bounds.end, None)
                        .map_err(Error::Host)?;
                }
                Ok(bounds)
            }
            Self::Connection => conn_line(scan, raw),
        }
    }
}

fn expect_line(scan: &mut request::Fields, raw: &[u8]) -> Result<Option<Bounds>, Error> {
    let (bounds, value) = match Bounds::literal::<{ packed("100-continue\r\n", 0) }>(raw) {
        Some(bounds) => (bounds, b"100-continue".as_slice()),
        None => {
            let Some(parsed) = Bounds::trim(raw)? else {
                return Ok(None);
            };
            parsed
        }
    };
    scan.message = scan.message.with_expect(value);
    Ok(Some(bounds))
}

fn conn_line(scan: &mut request::Fields, raw: &[u8]) -> Result<Option<Bounds>, Error> {
    let (value, bounds) =
        if let Some(bounds) = Bounds::literal::<{ packed("keep-alive\r\n", 0) }>(raw) {
            (Connection::KEEP_ALIVE, bounds)
        } else if let Some(bounds) = Bounds::literal::<{ packed("close\r\n", 0) }>(raw) {
            (Connection::CLOSE, bounds)
        } else {
            let Some((bounds, raw)) = Bounds::trim(raw)? else {
                return Ok(None);
            };
            let value = parse_connection(raw)?;
            (value, bounds)
        };
    scan.routing.connection.append(value);
    Ok(Some(bounds))
}
