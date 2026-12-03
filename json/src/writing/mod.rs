//! JSON sizing and encoding machinery.
use std::mem;

use escape::Split;
use exact::Overflow;
use o3::{
    alloc,
    buffer::write::{self, SpareExt as _, consume, spans},
    mem::Rejected,
};
use ryu;
use sark_http::{
    field::{Value, literal},
    h1::codec::numbers,
    payload::response::{
        Encode, bounded, dispatch, exact,
        headers::{Entry, Name},
        status::{self, Code},
    },
};

use crate::{Backing, Plain, Raw, Text, TextValue};

mod escape;

pub trait Write: write::Sink {
    fn put_str<T: TextValue + ?Sized>(&mut self, value: &T) -> Result<(), Self::Error> {
        let mut value = value.as_bytes();
        let Some(first) = Split::escape(&mut value) else {
            return self.put_plain(&Plain::admitted(value));
        };
        self.write_slice(b"\"")?;
        let mut next = Some(first);
        while let Some(split) = next {
            if !split.prefix.is_empty() {
                self.write_slice(split.prefix)?;
            }
            self.write_slice(split.token.bytes())?;
            next = Split::escape(&mut value);
        }
        if !value.is_empty() {
            self.write_slice(value)?;
        }
        self.write_slice(b"\"")
    }

    fn put_plain<T: Backing>(&mut self, value: &Plain<T>) -> Result<(), Self::Error> {
        self.write_slices([b"\"".as_slice(), value.as_slice(), b"\"".as_slice()])
    }

    fn put_u64(&mut self, value: u64) -> Result<(), Self::Error> {
        let mut digits;
        let bytes = if value < 100 {
            let pair = &numbers::raw::PAIRS[value as usize];
            if value < 10 { &pair[1..] } else { pair }
        } else {
            digits = [mem::MaybeUninit::uninit(); 20];
            numbers::raw::decimal_uninit(value, &mut digits)
        };
        self.write_slice(bytes)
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

impl<W: write::Sink> Write for W {}

const _: () = assert!(usize::BITS <= u64::BITS);

pub trait Size {
    fn json_size(&self) -> usize;
}

/// Sizing that can reject an unrepresentable encoded length.
pub trait TrySize {
    fn try_size(&self) -> Result<usize, Overflow>;
}

/// A checked upper bound that can be obtained without exact sizing.
pub trait TryMaxSize {
    type Error;

    fn try_max_size(&self) -> Result<usize, Self::Error>;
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

/// One nonempty sequence of object members, without enclosing braces.
/// Nonempty generated objects using decoding or `encode` implement this contract.
/// `FIRST` omits the leading comma; the size always excludes that comma and both braces.
pub trait Members {
    fn try_fields(&self) -> Result<usize, Overflow>;

    fn try_members<W: write::Sink, const FIRST: bool>(
        &self,
        writer: &mut W,
    ) -> Result<(), W::Error>;
}

impl<T: Members + ?Sized> Members for &T {
    fn try_fields(&self) -> Result<usize, Overflow> {
        T::try_fields(*self)
    }

    fn try_members<W: write::Sink, const FIRST: bool>(
        &self,
        writer: &mut W,
    ) -> Result<(), W::Error> {
        T::try_members::<W, FIRST>(*self, writer)
    }
}

impl Size for u64 {
    fn json_size(&self) -> usize {
        self.checked_ilog10().unwrap_or(0) as usize + 1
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
        let mut value = self;
        let mut len = Overflow::try_add(2, value.len())?;
        while let Some(split) = Split::escape(&mut value) {
            len = Overflow::try_add(len, split.token.overhead())?;
        }
        Ok(len)
    }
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

impl TrySize for String {
    fn try_size(&self) -> Result<usize, Overflow> {
        self.as_str().try_size()
    }
}

pub trait TryEncode: TrySize + Sized {
    /// Upper bound for try_size, or usize::MAX when unknown.
    const MAX_LEN: usize = usize::MAX;

    fn try_write<W: write::Sink>(&self, writer: &mut W) -> Result<(), W::Error>;

    /// Admits and writes one exact suffix, preserving the original prefix on failure.
    fn try_append(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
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

    fn try_encode(&self) -> Result<Vec<u8>, EncodeError> {
        let mut out = Vec::new();
        self.try_append(&mut out)?;
        Ok(out)
    }
}

impl TryEncode for u64 {
    const MAX_LEN: usize = 20;

    fn try_write<W: write::Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        writer.put_u64(*self)
    }
}

impl TryEncode for usize {
    const MAX_LEN: usize = <u64 as TryEncode>::MAX_LEN;

    fn try_write<W: write::Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        (*self as u64).try_write(writer)
    }
}

pub struct Body<T>(T);

/// A checked JSON response retaining only its bound and original encoder owner.
pub struct Response<T> {
    body: Body<T>,
    limit: usize,
}

static HEAD: [Entry<'static>; 1] = [Entry::new(
    literal!(Name::try_bytes(b"content-type")),
    literal!(Value::try_bytes(b"application/json")),
)];

impl<T> status::Source for Response<T> {
    type Value = ();

    #[inline]
    fn code((): ()) -> Code {
        Code::OK
    }
}

impl<T> Body<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T: TryEncode + TryMaxSize> Body<T> {
    /// Prepares an OK JSON response, checking its upper bound once before emission.
    /// The static JSON header imposes no lifetime requirement on the body.
    pub fn try_response(self) -> Result<Response<T>, Rejected<Self, T::Error>> {
        match self.0.try_max_size() {
            Ok(limit) => Ok(Response { body: self, limit }),
            Err(error) => Err(Rejected::new(self, error)),
        }
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, T: TryEncode> dispatch::Response<'req, 'd, D, Ranges>
    for Response<T>
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = o3::buffer::resident::bound::Unbounded;

    const BODY: sark_http::payload::Kind = sark_http::payload::Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.encoded::<false, Self>((), &HEAD, self)
    }
}

impl<T: TryEncode> exact::TryBody for Body<T> {
    fn try_len(&self) -> Result<usize, Overflow> {
        self.0.try_size()
    }
}

impl<T: TryEncode> Encode for Body<T> {
    const MAX_LEN: usize = T::MAX_LEN;

    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        self.0.try_write(out)
    }
}

impl<T: TryEncode> bounded::Body for Response<T> {
    fn max_len(&self) -> usize {
        self.limit
    }
}

impl<T: TryEncode> Encode for Response<T> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        self.body.encode(out)
    }
}
