//! Validated request ownership and projection.

use std::{borrow::Borrow, convert::Infallible, mem, num::NonZero, ops};

use dope_core::driver::schedule::sequence;
use o3::{
    buffer::storage::Shared,
    mem::{Rejected, rc},
};

use crate::{
    body,
    http::{
        field::{
            head::Qualities,
            metadata::{map::record, packed, section::storage},
        },
        h1::head::request,
    },
    request::frame::proof,
    route::{self, field::query::Plan},
};

pub mod binding;
mod bytes;
pub mod field;
pub mod frame;
pub mod query;
mod seal;
mod source;
pub mod span;

pub use bytes::Bytes;
pub(in crate::request) use seal::Seal;
pub use source::{
    Source,
    bound::{Bound, Layout},
};
use span::Span;

/// Exact request identity within one driver domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Id<'d>(sequence::Id<'d>);

/// Single-threaded request identity sequence for one bound application.
#[repr(transparent)]
pub struct Seq<'d>(sequence::Block<'d>);

impl<'d> Seq<'d> {
    pub fn new(sequence: sequence::Block<'d>) -> Self {
        Self(sequence)
    }

    pub fn try_next(&self) -> Result<Id<'d>, sequence::Exhausted> {
        Ok(Id(self.0.try_next()?))
    }
}

const _: () = {
    assert!(size_of::<Id<'static>>() == size_of::<usize>());
    assert!(size_of::<Option<Id<'static>>>() == size_of::<usize>());
    assert!(size_of::<Seq<'static>>() == 2 * size_of::<usize>());
};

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

    pub const fn end(self) -> usize {
        self.start() + self.len as usize
    }

    pub fn get(self, input: &[u8]) -> Option<&[u8]> {
        input.get(self.start()..self.end())
    }
}

const _: () = assert!(core::mem::size_of::<Target>() == 8);
const _: () = assert!(core::mem::size_of::<Option<Target>>() == 8);

pub trait Projection<R: route::Schema>: Seal {
    type Data<O: Source>;

    fn retained(head: &Self::Data<Shared>) -> usize;
    fn retain(head: Self::Data<storage::Bytes>) -> Self::Data<Shared>;
}

pub trait Read<R: route::Schema>: binding::Compressed<R> {
    type Layout: request::Projection;

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> Self::Data<O>;
}

pub enum Wire {}

impl Wire {
    pub fn try_bind<B: Plan<0>, O>(
        owner: O,
        layout: Layout,
        params: <B::Request as route::Schema>::RawParams,
        headers: <B::Request as Fields>::RawHeaders,
    ) -> Result<<Self as Projection<B::Request>>::Data<O>, Rejected<O, BindError>>
    where
        O: Source + Into<<O as Source>::Storage> + From<<O as Source>::Storage>,
    {
        if layout.target_in(owner.as_ref()).is_none() {
            return Err(Rejected::new(owner, BindError::Layout(Error::InvalidRange)));
        }
        binding::select::<B, _>(owner, layout, params, headers)
    }
}

pub struct Values<T, O = ()> {
    pub value: T,
    pub owner: O,
}

impl<T, O> Borrow<T> for Values<T, O> {
    fn borrow(&self) -> &T {
        &self.value
    }
}

impl<R: route::Schema> Read<R> for Wire {
    type Layout = Layout;

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> Self::Data<O> {
        head
    }
}

impl<R: route::Schema> Projection<R> for Wire {
    type Data<O: Source> = binding::Parsed<binding::Head<O, R::Frame>, R>;

    fn retained(head: &Self::Data<Shared>) -> usize {
        head.owner().as_ref().len()
    }

    fn retain(head: Self::Data<storage::Bytes>) -> Self::Data<Shared> {
        use proof::Shape as _;
        binding::Parsed {
            owner: R::Frame::retain(head.owner),
            headers: head.headers,
        }
    }
}

impl<R: route::Schema<Frame = proof::Plan, RawParams = ()>, T: From<R::RawHeaders> + Copy> Read<R>
    for Values<T>
{
    type Layout = ();

    fn project<O: Source>(head: binding::Parsed<binding::Head<O, R::Frame>, R>) -> T {
        let value = T::from(*head.headers());
        drop(head);
        value
    }
}

impl<R: route::Schema<Frame = proof::Plan, RawParams = ()>, T: From<R::RawHeaders> + Copy>
    Projection<R> for Values<T>
{
    type Data<O: Source> = T;

    fn retained(_: &T) -> usize {
        0
    }

    fn retain(head: T) -> T {
        head
    }
}

impl<R: route::Schema<Frame = proof::Plan>> Projection<R> for packed::Decoded {
    type Data<O: Source> = binding::Head<packed::Decoded<O>, R::Frame>;

    fn retained(head: &Self::Data<Shared>) -> usize {
        head.as_ref().len()
    }

    fn retain(head: Self::Data<storage::Bytes>) -> Self::Data<Shared> {
        binding::Head {
            owner: head.owner.retain(),
            form: head.form,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BindError {
    Layout(Error),
    Body(body::Error),
    Retain(rc::Error),
}

#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct BodyLen {
    len: usize,
}

impl BodyLen {
    pub const fn new(len: usize) -> Self {
        Self { len }
    }

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[doc(hidden)]
pub struct Parts<'d, P: proof::Shape = proof::Plan> {
    head: binding::Head<Shared, P>,
    id: Id<'d>,
}

impl<'d, P: proof::Shape> Parts<'d, P> {
    pub fn from_head(id: Id<'d>, head: binding::Head<Shared, P>) -> Self {
        Self { head, id }
    }

    #[doc(hidden)]
    pub const fn id(&self) -> Id<'d> {
        self.id
    }
}

const _: () = assert!(mem::size_of::<Parts<'static>>() <= 10 * mem::size_of::<usize>());
const _: () = assert!(
    mem::size_of::<Parts<'static, proof::Plan<1, 1, 0, (), proof::Peer>>>()
        <= mem::size_of::<Parts<'static>>()
);
