//! JSON sizing and encoding machinery.
use std::marker::PhantomData;

use exact::Overflow;
use o3::{
    alloc,
    buffer::{
        resident::bound::Unbounded,
        write::{self, SpareExt as _, consume, spans},
    },
    mem::Rejected,
};
use ryu;
use sark_http::{
    field::{self, Value, storage::Lower},
    h1::codec::numbers::Decimal,
    literal,
    payload::Kind,
    payload::response::{
        Encode, bounded, dispatch, encoded, exact,
        headers::{Application, Fields, Group, Line},
        status::{self, Code},
    },
};

use crate::{Backing, Plain, Raw, Text, TextValue, bytes::sealed::escape::Escape};

pub trait Write: write::Init {
    fn put_str<T: TextValue + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
        SplitText::new(value.as_bytes()).write(self)
    }

    fn put_plain<T: Backing>(&mut self, value: &Plain<T>) -> Result<(), Self::Error> {
        self.write_slices([b"\"".as_slice(), value.as_slice(), b"\"".as_slice()])
    }

    fn put_u64(&mut self, value: u64) -> Result<(), Self::Error> {
        self.try_init(Decimal::tabled(value).digits())
    }

    fn put_i64(&mut self, value: i64) -> Result<(), Self::Error> {
        if value < 0 {
            self.write_slice(b"-")?;
        }
        self.put_u64(value.unsigned_abs())
    }

    /// Writes a JSON number, or `null` for NaN and either infinity.
    fn put_f64(&mut self, value: f64) -> Result<(), Self::Error> {
        if value.is_finite() {
            self.write_slice(ryu::Buffer::new().format_finite(value).as_bytes())
        } else {
            self.write_slice(b"null")
        }
    }
}

impl<W: write::Init> Write for W {}

struct SplitText<'a> {
    tail: &'a [u8],
    first: Option<(&'a [u8], Escape)>,
}

impl<'a> SplitText<'a> {
    fn new(mut tail: &'a [u8]) -> Self {
        let first = Escape::split(&mut tail);
        Self { tail, first }
    }

    fn write<W: Write + ?Sized>(&self, out: &mut W) -> Result<(), W::Error> {
        let mut tail = self.tail;
        let mut next = self.first;
        if next.is_none() {
            return out.put_plain(&Plain::admitted(tail));
        }
        out.write_slice(b"\"")?;
        while let Some((prefix, token)) = next {
            out.write_pair(prefix, token.bytes())?;
            next = Escape::split(&mut tail);
        }
        out.write_pair(tail, b"\"")
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);

pub trait Size {
    fn json_size(&self) -> usize;
}

/// Sizing that can reject an unrepresentable encoded length.
pub trait TrySize {
    fn try_size(&self) -> Result<usize, Overflow>;
}

impl<T: Size + ?Sized> TrySize for T {
    fn try_size(&self) -> Result<usize, Overflow> {
        Ok(self.json_size())
    }
}

/// Generated sequence code keeps each value alive while borrowing its encoder.
#[doc(hidden)]
#[derive(Debug)]
pub struct Item<T>(pub T);

impl<T: Copy + IntoIterator> IntoIterator for &Item<T> {
    type Item = T::Item;
    type IntoIter = T::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        IntoIterator::into_iter(self.0)
    }
}

impl<'inner, T: ?Sized> IntoIterator for Item<&&'inner T>
where
    &'inner T: IntoIterator,
{
    type Item = <&'inner T as IntoIterator>::Item;
    type IntoIter = <&'inner T as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        IntoIterator::into_iter(*self.0)
    }
}

#[doc(hidden)]
pub trait Nested<'a> {
    type Value: TrySize + ?Sized + 'a;

    fn into_ref(self) -> &'a Self::Value;
}

impl<'a, T: TrySize + ?Sized> Nested<'a> for Item<&'a T> {
    type Value = T;

    fn into_ref(self) -> &'a Self::Value {
        self.0
    }
}

impl<'a, T: TrySize> Nested<'a> for &'a Item<T> {
    type Value = T;

    fn into_ref(self) -> &'a Self::Value {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EncodeError {
    Size(Overflow),
    Allocate(alloc::Error),
    Capacity(consume::Error),
    Length(spans::Gap),
}

#[doc(hidden)]
pub trait Members {
    fn fields_size<const OBJECT: bool>(&self) -> Result<usize, Overflow>;

    fn write_fields<W: write::Init, const OBJECT: bool, const FIRST: bool>(
        &self,
        writer: &mut W,
    ) -> Result<(), W::Error>;
}

impl<T: Members + ?Sized> Members for &T {
    fn fields_size<const OBJECT: bool>(&self) -> Result<usize, Overflow> {
        T::fields_size::<OBJECT>(*self)
    }

    fn write_fields<W: write::Init, const OBJECT: bool, const FIRST: bool>(
        &self,
        writer: &mut W,
    ) -> Result<(), W::Error> {
        T::write_fields::<W, OBJECT, FIRST>(*self, writer)
    }
}

impl Size for u64 {
    fn json_size(&self) -> usize {
        Decimal::tabled(*self).width()
    }
}

impl Size for usize {
    fn json_size(&self) -> usize {
        (*self as u64).json_size()
    }
}

impl Size for i64 {
    fn json_size(&self) -> usize {
        self.unsigned_abs().json_size() + usize::from(*self < 0)
    }
}

impl Size for f64 {
    fn json_size(&self) -> usize {
        if self.is_finite() {
            ryu::Buffer::new().format_finite(*self).len()
        } else {
            4
        }
    }
}

impl TrySize for [u8] {
    fn try_size(&self) -> Result<usize, Overflow> {
        text_size(self, Overflow::try_add(2, self.len())?)
    }
}

fn text_size(mut tail: &[u8], mut len: usize) -> Result<usize, Overflow> {
    while let Some((_, token)) = Escape::split(&mut tail) {
        len = Overflow::try_add(len, token.overhead())?;
    }
    Ok(len)
}

impl<T: Backing> TrySize for Text<T> {
    fn try_size(&self) -> Result<usize, Overflow> {
        self.as_slice().try_size()
    }
}

impl<T: Backing> TrySize for Plain<T> {
    fn try_size(&self) -> Result<usize, Overflow> {
        Overflow::try_add(2, self.len())
    }
}

impl<T: Backing> TrySize for Raw<T> {
    fn try_size(&self) -> Result<usize, Overflow> {
        Ok(self.len())
    }
}

impl TrySize for str {
    fn try_size(&self) -> Result<usize, Overflow> {
        self.as_bytes().try_size()
    }
}

impl TrySize for &str {
    fn try_size(&self) -> Result<usize, Overflow> {
        str::try_size(self)
    }
}

impl TrySize for String {
    fn try_size(&self) -> Result<usize, Overflow> {
        self.as_str().try_size()
    }
}

pub trait TryEncode: Sized {
    /// Upper bound for try_size, or usize::MAX when unknown.
    const MAX_LEN: usize = usize::MAX;

    fn try_write<W: write::Init>(&self, writer: &mut W) -> Result<(), W::Error>;

    fn prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>>
    where
        Self: TrySize,
    {
        match self.try_size() {
            Ok(len) => Ok((len, Body::<Self>(self))),
            Err(error) => Err(Rejected::new(self, error)),
        }
    }

    /// Admits and writes one exact suffix, preserving the original prefix on failure.
    fn try_append(&self, out: &mut Vec<u8>) -> Result<(), EncodeError>
    where
        Self: TrySize,
    {
        let expected = self.try_size().map_err(EncodeError::Size)?;
        consume::Error::check(expected, u32::MAX as usize).map_err(EncodeError::Capacity)?;
        let mut staged =
            write::Staged::try_grow(out, expected as u32).map_err(EncodeError::Allocate)?;
        let mut spare = staged.spare();
        self.try_write(&mut spare).map_err(EncodeError::Capacity)?;
        spare.try_complete().map_err(EncodeError::Length)?;
        staged.commit();
        Ok(())
    }

    fn try_encode(&self) -> Result<Vec<u8>, EncodeError>
    where
        Self: TrySize,
    {
        let mut out = Vec::new();
        self.try_append(&mut out)?;
        Ok(out)
    }
}

impl TryEncode for &str {
    fn try_write<W: write::Init>(&self, writer: &mut W) -> Result<(), W::Error> {
        writer.put_str(*self)
    }
}

/// A borrowed string with its exact JSON length and first escape retained.
pub struct PreparedText<'a> {
    split: SplitText<'a>,
    len: usize,
}

impl<'a> TryFrom<&'a str> for PreparedText<'a> {
    type Error = Overflow;

    fn try_from(text: &'a str) -> Result<Self, Self::Error> {
        let len = Overflow::try_add(2, text.len())?;
        let split = SplitText::new(text.as_bytes());
        let len = if let Some((_, token)) = split.first {
            text_size(split.tail, Overflow::try_add(len, token.overhead())?)?
        } else {
            len
        };
        Ok(Self { split, len })
    }
}

impl TrySize for PreparedText<'_> {
    fn try_size(&self) -> Result<usize, Overflow> {
        Ok(self.len)
    }
}

impl TryEncode for PreparedText<'_> {
    fn try_write<W: write::Init>(&self, writer: &mut W) -> Result<(), W::Error> {
        self.split.write(writer)
    }
}

impl TryEncode for u64 {
    const MAX_LEN: usize = 20;

    fn try_write<W: write::Init>(&self, writer: &mut W) -> Result<(), W::Error> {
        writer.put_u64(*self)
    }

    fn prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>> {
        Ok(Decimal::new(self).prepared())
    }
}

impl TryEncode for usize {
    const MAX_LEN: usize = <u64 as TryEncode>::MAX_LEN;

    fn try_write<W: write::Init>(&self, writer: &mut W) -> Result<(), W::Error> {
        (*self as u64).try_write(writer)
    }

    fn prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>> {
        Ok(Decimal::new(self as u64).prepared())
    }
}

pub struct Body<T, const STATIC_MAX: bool = true>(T);

pub struct Response<T, L = ()> {
    body: T,
    limit: L,
}

impl<T, L> status::Constant for Response<T, L> {
    const CODE: Code = Code::OK;
}

impl<T, L> Fields for Response<T, L> {
    const FIELDS: Group<'static> = {
        const ENTRIES: [field::Entry<'_, Application>; 1] = [field::Entry::new(
            literal!(Lower::try_header(b"content-type")),
            literal!(Value::try_bytes(b"application/json")),
        )];
        literal!(Group::try_new(
            &ENTRIES,
            b"content-type: application/json\r\n"
        ))
    };

    type Lines = Line<Self, 0>;
}

impl<T> Body<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T: TryEncode> Response<T, usize> {
    pub const fn new(body: T, limit: usize) -> Self {
        Self { body, limit }
    }
}

impl<T: write::raw::Bounded> Response<T> {
    pub const fn bounded(body: T) -> Self {
        Self { body, limit: () }
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, T, L> dispatch::Emit<'req, 'd, D, Ranges> for Response<T, L>
where
    Self: bounded::Body,
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = Unbounded;

    const BODY: Kind = Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.encoded::<false, Self>((), PhantomData::<Self>, self)
    }
}

impl<T: TryEncode + TrySize> exact::TryBody for Body<T> {
    fn try_prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>> {
        self.0.prepare().map_err(|rejected| {
            let (value, cause) = rejected.into_parts();
            Rejected::new(Body(value), cause)
        })
    }
}

impl<T: TryEncode, const STATIC_MAX: bool> Encode for Body<T, STATIC_MAX> {
    const MAX_LEN: usize = if STATIC_MAX { T::MAX_LEN } else { usize::MAX };

    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Init<Error = consume::Error>,
    {
        self.0.try_write(out)
    }
}

impl<T: write::raw::Bounded> bounded::Body for Response<T> {
    fn prepare(self) -> impl encoded::raw::Prepared {
        encoded::raw::Bounded(self.body)
    }
}

impl<T: TryEncode> bounded::Body for Response<T, usize> {
    fn prepare(self) -> impl encoded::raw::Prepared {
        (self.limit, Body::<_, false>(self.body))
    }
}
