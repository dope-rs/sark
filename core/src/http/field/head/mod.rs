pub mod headers;
pub(super) mod known;

use core::{fmt::NumBuffer, mem, num::NonZero};
use headers::Bounds;

use crate::http::{
    field::{
        Entry, Sink, Source,
        metadata::map::record,
        scan::{Bytes, Outcome},
        text::IntError,
        trim_ows_end, trim_ows_start,
    },
    h1::{
        field::{self, TokenError, value},
        head::request::{Coding, Message},
        switch, target,
    },
    payload::compress::dynamic::ENTRY_OVERHEAD,
};

pub struct Length<'a>(Option<&'a [u8]>);

impl<'a> Length<'a> {
    pub fn new(value: Option<u64>, digits: &'a mut NumBuffer<u64>) -> Self {
        Self(value.map(|value| value.format_into(digits).as_bytes()))
    }
}

impl Source for Length<'_> {
    const SECTION_SIZE: Option<usize> =
        Some(Name::ContentLength.wire().len() + u64::MAX.ilog10() as usize + 1 + ENTRY_OVERHEAD);

    fn emit<'field, Out: Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        match self.0 {
            Some(digits) => sink.entry(Entry::from_record(record::Entry::new(
                Name::ContentLength.wire(),
                digits,
            ))),
            None => Ok(sink),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    Value,
    Connection(TokenError),
    ContentLength(IntError),
    TransferEncoding(value::Error),
    Host(target::HostError),
    Message(field::Error),
    Upgrade(switch::UpgradeError),
}

const _: () = {
    assert!(mem::size_of::<Error>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Error>>() == mem::size_of::<Error>());
    assert!(!mem::needs_drop::<Error>());
};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Flags(u16);

impl Flags {
    const GZIP_SEEN: u16 = 1 << 3;
    const IDENTITY_SEEN: u16 = 1 << 4;
    const GZIP_EXCLUDED: u16 = 1 << 5;
    const WILDCARD_ALLOWED: u16 = 1 << 6;
    const WILDCARD_EXCLUDED: u16 = 1 << 7;
    const IDENTITY_EXCLUDED: u16 = 1 << 8;

    fn is_set(self, bit: u16) -> bool {
        (self.0 & bit) != 0
    }

    fn set(&mut self, bit: u16) {
        self.0 |= bit;
    }

    /// Accumulates supported coding admission across all field lines. An explicit
    /// gzip member overrides the wildcard, and an explicit zero remains excluded.
    fn try_apply(&mut self, message: &mut Message, raw: &[u8]) -> Result<(), Error> {
        let (next, []) = Qualities::scan::<0>(raw)?;
        message.set_coding(self.append(next));
        Ok(())
    }

    fn append(&mut self, next: Self) -> Coding {
        self.0 |= next.0;
        let gzip = if self.is_set(Self::GZIP_SEEN) {
            !self.is_set(Self::GZIP_EXCLUDED)
        } else {
            self.is_set(Self::WILDCARD_ALLOWED) && !self.is_set(Self::WILDCARD_EXCLUDED)
        };
        let identity = if self.is_set(Self::IDENTITY_SEEN) {
            !self.is_set(Self::IDENTITY_EXCLUDED)
        } else {
            !self.is_set(Self::WILDCARD_EXCLUDED)
        };
        Coding::from_flags(identity, gzip)
    }
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Name {
    Invalid,
    Method,
    Scheme,
    Path,
    Status,
    Authority,
    Protocol,
    Host,
    Connection,
    ContentLength,
    TransferEncoding,
    Expect,
    AcceptEncoding,
    Te,
    KeepAlive,
    ProxyConnection,
    Upgrade,
    Regular,
}

impl Name {
    pub const fn wire(&self) -> &[u8] {
        match self {
            Self::Method => b":method",
            Self::Scheme => b":scheme",
            Self::Path => b":path",
            Self::Status => b":status",
            Self::Authority => b":authority",
            Self::Protocol => b":protocol",
            Self::Host => known::HOST.as_bytes(),
            Self::Connection => known::CONNECTION.as_bytes(),
            Self::ContentLength => known::CONTENT_LENGTH.as_bytes(),
            Self::TransferEncoding => known::TRANSFER_ENCODING.as_bytes(),
            Self::Expect => known::EXPECT.as_bytes(),
            Self::AcceptEncoding => known::ACCEPT_ENCODING.as_bytes(),
            Self::Te => known::TE.as_bytes(),
            Self::KeepAlive => known::KEEP_ALIVE.as_bytes(),
            Self::ProxyConnection => known::PROXY_CONNECTION.as_bytes(),
            Self::Upgrade => known::UPGRADE.as_bytes(),
            Self::Invalid | Self::Regular => b"",
        }
    }

    pub fn from_h1(name: &[u8]) -> Option<Self> {
        let known = match name.len() {
            4 => Self::Host,
            6 => Self::Expect,
            7 => Self::Upgrade,
            10 if name.first()?.eq_ignore_ascii_case(&b'k') => Self::KeepAlive,
            10 => Self::Connection,
            14 => Self::ContentLength,
            15 => Self::AcceptEncoding,
            17 => Self::TransferEncoding,
            _ => return None,
        };
        name.eq_ignore_ascii_case(known.wire()).then_some(known)
    }
}

pub const MAX_HEADER_LINE_BYTES: usize = 8 * 1024;

const GZIP: usize = 0;
const BR: usize = 1;
const IDENTITY: usize = 2;
const WILDCARD: usize = 3;

type Weights<const N: usize> = [NonZero<u16>; N];

/// Coding qualities use 0..=1000; repeated explicit qualities use their minimum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Qualities(Weights<4>);

impl Default for Qualities {
    fn default() -> Self {
        Self([NonZero::<u16>::MAX; 4])
    }
}

impl Qualities {
    pub fn try_parse(raw: &[u8]) -> Result<Self, Error> {
        let (_, values) = Self::scan::<4>(raw)?;
        Ok(Self(values))
    }

    pub(in crate::http) fn try_apply(
        message: &mut Message,
        flags: &mut Flags,
        raw: &[u8],
    ) -> Result<Self, Error> {
        let (next, values) = Self::scan::<4>(raw)?;
        message.set_coding(flags.append(next));
        Ok(Self(values))
    }

    pub(in crate::http) fn scan_line(
        message: &mut Message,
        flags: &mut Flags,
        raw: &[u8],
    ) -> Result<Option<(Bounds, Self)>, Error> {
        Ok(Self::line::<4>(message, flags, raw)?.map(|(bounds, values)| (bounds, Self(values))))
    }

    fn line<const N: usize>(
        message: &mut Message,
        flags: &mut Flags,
        raw: &[u8],
    ) -> Result<Option<(Bounds, Weights<N>)>, Error> {
        let value = trim_ows_start(raw);
        let (next, values, rest) = Self::members::<N>(value);
        match rest {
            [b'\r', b'\n', ..] => {
                let tail = raw.len() - rest.len();
                let start = raw.len() - value.len();
                let end = start + trim_ows_end(&value[..tail - start]).len();
                message.set_coding(flags.append(next));
                Ok(Some((Bounds::new(tail, start, end), values)))
            }
            [] | [b'\r'] => Ok(None),
            rest => match Bytes::new(rest).line() {
                Outcome::Partial => Ok(None),
                Outcome::Found(_) | Outcome::Invalid { .. } => Err(Error::Value),
            },
        }
    }

    pub fn append(&mut self, other: Self) {
        for (target, value) in self.0.iter_mut().zip(other.0) {
            *target = (*target).min(value);
        }
    }

    pub fn gzip(self) -> u16 {
        Self::resolve(self.0[GZIP], self.0[WILDCARD])
    }

    pub fn br(self) -> u16 {
        Self::resolve(self.0[BR], self.0[WILDCARD])
    }

    fn resolve(value: NonZero<u16>, wildcard: NonZero<u16>) -> u16 {
        match value {
            value if value != NonZero::<u16>::MAX => value.get() - 1,
            _ if wildcard != NonZero::<u16>::MAX => wildcard.get() - 1,
            _ => 0,
        }
    }

    pub fn identity(self) -> u16 {
        match self.0[IDENTITY] {
            q if q != NonZero::<u16>::MAX => q.get() - 1,
            _ if self.0[WILDCARD] == NonZero::<u16>::MIN => 0,
            _ => 1000,
        }
    }

    fn scan<const N: usize>(raw: &[u8]) -> Result<(Flags, Weights<N>), Error> {
        match Self::members(trim_ows_start(raw)) {
            (next, values, []) => Ok((next, values)),
            _ => Err(Error::Value),
        }
    }

    fn members<const N: usize>(mut raw: &[u8]) -> (Flags, Weights<N>, &[u8]) {
        let mut next = Flags::default();
        let mut values = [NonZero::<u16>::MAX; N];
        while !raw.is_empty() {
            let (token, rest) = Bytes::new(raw).token();
            let (quality, rest) = match trim_ows_start(rest) {
                rest @ [b';', param @ ..] if !token.is_empty() => match Self::quality::<N>(param) {
                    Ok(pair) => pair,
                    Err(_) => return (next, values, rest),
                },
                rest => (if N == 0 { 1 } else { 1000 }, rest),
            };
            let slot = if token.eq_ignore_ascii_case(b"gzip") {
                next.set(Flags::GZIP_SEEN);
                if quality == 0 {
                    next.set(Flags::GZIP_EXCLUDED);
                }
                GZIP
            } else if token == b"*" {
                next.set(if quality != 0 {
                    Flags::WILDCARD_ALLOWED
                } else {
                    Flags::WILDCARD_EXCLUDED
                });
                WILDCARD
            } else if N != 0 && token.eq_ignore_ascii_case(b"br") {
                BR
            } else if token.eq_ignore_ascii_case(b"identity") {
                next.set(Flags::IDENTITY_SEEN);
                if quality == 0 {
                    next.set(Flags::IDENTITY_EXCLUDED);
                }
                IDENTITY
            } else {
                N
            };
            if let Some(target) = values.get_mut(slot)
                && let Some(value) = NonZero::new(quality + 1)
            {
                *target = (*target).min(value);
            }
            match rest {
                [b',', tail @ ..] => raw = trim_ows_start(tail),
                _ => return (next, values, rest),
            }
        }
        (next, values, raw)
    }

    /// The quality grammar has only four significant digits; parsing it directly
    /// keeps malformed controls and parameters out of the admitted field value.
    fn quality<const N: usize>(param: &[u8]) -> Result<(u16, &[u8]), Error> {
        let [b'q' | b'Q', b'=', whole @ (b'0' | b'1'), rest @ ..] = trim_ows_start(param) else {
            return Err(Error::Value);
        };
        let mut quality = u16::from(*whole == b'1') * if N == 0 { 1 } else { 1000 };
        let mut tail = rest;
        if let Some(fraction) = rest.strip_prefix(b".") {
            tail = fraction;
            for scale in [100, 10, 1] {
                let [digit @ b'0'..=b'9', next @ ..] = tail else {
                    break;
                };
                if *whole == b'1' && *digit != b'0' {
                    return Err(Error::Value);
                }
                if N == 0 {
                    quality |= u16::from(*digit != b'0');
                } else {
                    quality += u16::from(*digit - b'0') * scale;
                }
                tail = next;
            }
        }
        Ok((quality, trim_ows_start(tail)))
    }
}
