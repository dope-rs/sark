use core::{convert::Infallible, num::NonZero, ops};

use crate::field::{
    head::Qualities,
    metadata::{block, map::record, section::storage},
};

mod bound;
pub mod query;
pub mod span;
pub use bound::Bound;

mod bytes;
mod id;
mod seq;
mod source;

pub use bytes::Bytes;
pub use id::Id;
pub use seq::Seq;
pub use source::Source;
use span::Span;

#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag(u16);

impl Tag {
    pub const fn new(actual: u16) -> Self {
        Self(actual)
    }

    pub const fn actual(self) -> u16 {
        self.0
    }
}

pub trait Slot: Copy {
    fn into_tag(self) -> storage::Slot;

    fn from_tag(tag: storage::Slot) -> Result<Self, Tag>;
}

#[derive(Clone, Copy)]
pub enum Prefix<S> {
    User(S, usize),
    Miss(usize),
    Short,
}

pub trait Fields: Sized {
    type Header: Slot;
    type RawHeaders: Copy + Default;
    type Error;

    const FULL: bool = false;
    const ENCODING: bool = false;

    fn prefix(input: &[u8]) -> Prefix<Self::Header>;

    fn slice(name: &[u8]) -> Option<Self::Header>;

    fn span(name: record::Span<'_>) -> Option<Self::Header>;

    fn set(
        headers: &mut Self::RawHeaders,
        slot: Self::Header,
        value: &[u8],
        span: Span,
        encoding: Option<Qualities>,
    ) -> Result<(), Self::Error>;

    fn assign(
        headers: &mut Self::RawHeaders,
        slot: Option<Self::Header>,
        value: &[u8],
        span: Span,
        encoding: Option<Qualities>,
    ) -> Result<(), Self::Error> {
        match slot {
            Some(slot) => Self::set(headers, slot, value, span, encoding),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Discard {}

impl Slot for Discard {
    fn into_tag(self) -> storage::Slot {
        match self {}
    }

    fn from_tag(tag: storage::Slot) -> Result<Self, Tag> {
        Err(Tag::new(tag.get() as u16))
    }
}

pub trait Unselected {
    type Storage: Copy + Default;
    type Failure;
    const RETAIN: bool = false;
}

impl Unselected for () {
    type Storage = ();
    type Failure = Infallible;
}

impl<T: Unselected> Fields for T {
    type Header = Discard;
    type RawHeaders = T::Storage;
    type Error = T::Failure;

    const FULL: bool = T::RETAIN;

    fn prefix(_: &[u8]) -> Prefix<Discard> {
        Prefix::Miss(0)
    }

    fn slice(_: &[u8]) -> Option<Discard> {
        None
    }

    fn span(_: record::Span<'_>) -> Option<Discard> {
        None
    }

    fn set(
        _: &mut Self::RawHeaders,
        slot: Discard,
        _: &[u8],
        _: Span,
        _: Option<Qualities>,
    ) -> Result<(), Self::Error> {
        match slot {}
    }
}

const _: () = {
    assert!(core::mem::size_of::<Tag>() == core::mem::size_of::<u16>());
    assert!(core::mem::size_of::<Discard>() == 0);
};

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeError {
    Order {
        start: usize,
        end: usize,
        capacity: usize,
    },
    Bounds {
        start: usize,
        end: usize,
        capacity: usize,
    },
}

impl RangeError {
    pub fn get(raw: &[u8], range: ops::Range<usize>) -> Result<&[u8], Self> {
        let start = range.start;
        let end = range.end;
        let capacity = raw.len();
        if start > end {
            return Err(Self::Order {
                start,
                end,
                capacity,
            });
        }
        raw.get(start..end).ok_or(Self::Bounds {
            start,
            end,
            capacity,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Form {
    Path = 0,
    Root = 1,
    Asterisk = 2,
    Authority = 3,
    Extended = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Span(span::Error),
    InvalidRange,
    OutOfBounds,
    MissingAuthority,
}

impl From<span::Error> for Error {
    fn from(error: span::Error) -> Self {
        Self::Span(error)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Target {
    packed_start_form_plus_one: NonZero<u32>,
    len: u32,
}

const TARGET_LANE: usize = 16;

fn is_invalid<const N: usize>(lane: &[u8; N]) -> bool {
    let mut invalid = false;
    for &byte in lane {
        invalid |= (byte <= 0x20) | (byte == 0x7f);
    }
    invalid
}

impl Target {
    const FORM_BITS: u32 = 3;
    const FORM_MASK: u32 = (1 << Self::FORM_BITS) - 1;

    pub fn is_valid(bytes: &[u8]) -> bool {
        let (blocks, tail) = bytes.as_chunks::<{ TARGET_LANE * 4 }>();
        for block in blocks {
            if is_invalid(block) {
                return false;
            }
        }
        let (lanes, tail) = tail.as_chunks::<TARGET_LANE>();
        for lane in lanes {
            if is_invalid(lane) {
                return false;
            }
        }
        tail.iter().all(|&byte| byte > 0x20 && byte != 0x7f)
    }

    pub const fn check_start(start: usize) -> Result<(), Error> {
        if start > span::MAX_START as usize {
            Err(Error::OutOfBounds)
        } else {
            Ok(())
        }
    }

    pub const fn from_span(form: Form, span: Span) -> Result<Self, Error> {
        if let Err(error) = Self::check_start(span.start()) {
            return Err(error);
        }
        Ok(Self::packed(form, span))
    }

    pub(crate) const fn from_checked(form: Form, start: span::Start, end: u32) -> Self {
        Self::packed(form, start.to(end))
    }

    const fn packed(form: Form, span: Span) -> Self {
        let packed = ((span.start() as u32) << Self::FORM_BITS) | form as u32;
        let packed = NonZero::<u32>::MIN.saturating_add(packed);
        Self {
            packed_start_form_plus_one: packed,
            len: span.len() as u32,
        }
    }

    pub const fn form(self) -> Form {
        match (self.packed_start_form_plus_one.get() - 1) & Self::FORM_MASK {
            0 => Form::Path,
            1 => Form::Root,
            2 => Form::Asterisk,
            3 => Form::Authority,
            4..=u32::MAX => Form::Extended,
        }
    }

    pub const fn start(self) -> usize {
        ((self.packed_start_form_plus_one.get() - 1) >> Self::FORM_BITS) as usize
    }

    pub const fn len(self) -> usize {
        self.len as usize
    }

    pub const fn is_empty(self) -> bool {
        self.len == 0
    }

    pub const fn end(self) -> usize {
        self.start() + self.len()
    }

    pub fn get(self, input: &[u8]) -> Option<&[u8]> {
        input.get(self.start()..self.end())
    }
}

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    target: Target,
    authority: Option<Span>,
    route: Option<Span>,
}

impl Layout {
    /// The single checked construction path for a retained layout: the target
    /// span is packed for `form` and the companion spans are proved to sit
    /// inside that target before they are stored.
    pub fn try_new(
        form: Form,
        target: Span,
        peer: Option<Span>,
        route: Option<Span>,
    ) -> Result<Self, Error> {
        let layout = Self::new(Target::from_span(form, target)?, peer, route);
        if layout.is_shaped() {
            Ok(layout)
        } else {
            Err(Error::InvalidRange)
        }
    }

    /// Stores pre-packed parts without re-checking the shape they must share.
    ///
    /// Binding must prove the shape, ranges and bytes for the exact owner,
    /// either with [`Self::is_valid`] or by preserving parser admission.
    pub const fn new(target: Target, peer: Option<Span>, route: Option<Span>) -> Self {
        Self {
            target,
            authority: peer,
            route,
        }
    }

    fn from_kept(
        owner: &[u8],
        path: Option<ops::Range<usize>>,
        path_len: Option<usize>,
        pseudo: Option<ops::Range<usize>>,
        host: Option<ops::Range<usize>>,
        plan: block::Plan,
    ) -> Result<Self, Error> {
        let path = checked_span(path)?;
        let pseudo = checked_span(pseudo)?;
        let host = checked_span(host)?;
        if path.is_some_and(|span| span.end() > owner.len())
            || pseudo.is_some_and(|span| span.end() > owner.len())
            || host.is_some_and(|span| span.end() > owner.len())
        {
            return Err(Error::InvalidRange);
        }
        let layout = Self::from_spans(path, path_len, pseudo, host, plan)?;
        if layout.target_in(owner).is_some() {
            Ok(layout)
        } else {
            Err(Error::InvalidRange)
        }
    }

    fn from_spans(
        path: Option<Span>,
        path_len: Option<usize>,
        pseudo: Option<Span>,
        host: Option<Span>,
        plan: block::Plan,
    ) -> Result<Self, Error> {
        let selected = match plan.authority() {
            block::Authority::None => None,
            block::Authority::Pseudo | block::Authority::Target => pseudo,
            block::Authority::Host => host,
        };
        let (target, peer, route) = match plan.form() {
            block::Form::Path | block::Form::ExtendedConnect => {
                let target = path.ok_or(Error::InvalidRange)?;
                let len = path_len.ok_or(Error::InvalidRange)?;
                let route = Span::checked(target.start(), len).map_err(Error::Span)?;
                (target, selected, Some(route))
            }
            block::Form::Asterisk => (path.ok_or(Error::InvalidRange)?, selected, None),
            block::Form::Connect => (selected.ok_or(Error::MissingAuthority)?, None, None),
        };
        let form = match plan.form() {
            block::Form::Path => Form::Path,
            block::Form::Asterisk => Form::Asterisk,
            block::Form::Connect => Form::Authority,
            block::Form::ExtendedConnect => Form::Extended,
        };
        let target = Target::from_span(form, target)?;
        Ok(Self::new(target, peer, route))
    }

    pub const fn target(self) -> Target {
        self.target
    }

    pub const fn authority(self) -> Option<Span> {
        if matches!(self.target.form(), Form::Authority) {
            Some(Span::from_target(self.target))
        } else {
            self.authority
        }
    }

    pub const fn route(self) -> Option<Span> {
        self.route
    }

    pub fn route_path(self, owner: &[u8]) -> Option<&[u8]> {
        match self.target.form() {
            Form::Root => Some(b"/"),
            Form::Asterisk | Form::Authority => Some(b"*"),
            Form::Path | Form::Extended => self.route?.get(owner),
        }
    }

    pub fn authority_in(self, owner: &[u8]) -> Option<&[u8]> {
        self.authority()?.get(owner)
    }

    pub const fn require(self) -> Result<Self, Error> {
        if matches!(self.target.form(), Form::Authority) || self.authority.is_some() {
            Ok(self)
        } else {
            Err(Error::MissingAuthority)
        }
    }

    /// The owner-independent structure every retained layout shares.
    const fn is_shaped(self) -> bool {
        match self.target.form() {
            Form::Path | Form::Extended => match self.route {
                Some(route) => {
                    route.start() >= self.target.start() && route.end() <= self.target.end()
                }
                None => false,
            },
            Form::Root => match self.route {
                Some(route) => {
                    route.is_empty()
                        && route.start() >= self.target.start()
                        && route.start() <= self.target.end()
                }
                None => false,
            },
            Form::Asterisk | Form::Authority => self.route.is_none(),
        }
    }

    pub fn is_valid(self, owner: &[u8]) -> bool {
        self.authority.is_none_or(|span| span.end() <= owner.len())
            && self.target_in(owner).is_some_and(Target::is_valid)
    }

    pub fn target_in(self, owner: &[u8]) -> Option<&[u8]> {
        if !self.is_shaped() {
            return None;
        }
        let target = self.target.get(owner)?;
        let shaped = match self.target.form() {
            Form::Path | Form::Extended => self.route.is_some_and(|route| {
                route.end() == self.target.end() || owner.get(route.end()) == Some(&b'?')
            }),
            Form::Root => self.route.is_some_and(|route| {
                route.start() == self.target.end() || owner.get(route.start()) == Some(&b'?')
            }),
            Form::Asterisk => target == b"*",
            Form::Authority => true,
        };
        shaped.then_some(target)
    }
}

fn checked_span(range: Option<ops::Range<usize>>) -> Result<Option<Span>, Error> {
    range.map(Span::from_range).transpose().map_err(Error::Span)
}

const _: () = assert!(core::mem::size_of::<Target>() == 8);
const _: () = assert!(core::mem::size_of::<Option<Target>>() == 8);
const _: () = assert!(core::mem::size_of::<Layout>() == 24);
