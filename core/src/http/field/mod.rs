#[doc(hidden)]
pub mod base64;
pub mod date;
pub mod head;
pub mod metadata;
pub mod scan;
mod sealed;
pub mod storage;
pub mod text;

use std::{
    iter::{self, Copied},
    marker::PhantomData,
    ops::ControlFlow,
    slice,
};

use o3::buffer::write;

pub use sealed::{lower::Lower, name::Name, value::Value};

/// Requires successful field admission at compile time.
/// Invalid input fails during constant evaluation.
#[macro_export]
macro_rules! literal {
    ($value:expr $(,)?) => {
        const {
            match $value {
                ::core::result::Result::Ok(value) => value,
                ::core::result::Result::Err(_) => ::core::panic!("literal"),
            }
        }
    };
}

use crate::http::numbers;
use metadata::{hpack::huffman::source::Shorter, map::record, section::ListSize};
use storage::encoded;

use crate::http::payload::{
    compress::dynamic,
    response::{
        headers::{self, Application, Group},
        status,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty,
    InvalidByte { index: usize, byte: u8 },
}

/// Compression permission retained with one HTTP field line.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Indexing {
    #[default]
    Allowed,
    Never,
}

impl Indexing {
    const fn from_byte(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Allowed),
            1 => Some(Self::Never),
            _ => None,
        }
    }
}

/// A generated field value with an exact encoded length.
pub trait Encode: encoded::Encoded {
    fn encoded_len(&self) -> usize;

    /// Stops at the first rejected fragment and preserves its exact error.
    fn try_write<W: write::Sink>(self, out: &mut W) -> Result<(), W::Error>;
}

pub trait Constant<Scope: Copy = ()> {
    const ENTRY: Entry<'static, Scope>;
    const HUFFMAN: Option<Shorter<'static>> = None;
}

pub trait Origin: Copy {
    const DECLARED: Option<Self> = None;
    const FIELD: Option<Entry<'static>>;
    const HUFFMAN: Option<Shorter<'static>> = None;
    fn record(&self) -> record::Entry<'_>;
}

impl Origin for record::Entry<'_> {
    const FIELD: Option<Entry<'static>> = None;
    fn record(&self) -> record::Entry<'_> {
        *self
    }
}

impl<C: Constant> Origin for PhantomData<C> {
    const DECLARED: Option<Self> = Some(PhantomData);
    const FIELD: Option<Entry<'static>> = Some(C::ENTRY);
    const HUFFMAN: Option<Shorter<'static>> = C::HUFFMAN;
    fn record(&self) -> record::Entry<'_> {
        C::ENTRY.as_record()
    }
}

struct Wire<C>(PhantomData<fn() -> C>);

impl<C: Constant<Application>> Constant for Wire<C> {
    const ENTRY: Entry<'static> = Entry::from_record(C::ENTRY.as_record());
    const HUFFMAN: Option<Shorter<'static>> = C::HUFFMAN;
}

/// Receives one synchronous semantic field plan without staging storage.
pub trait Sink<'field, Scope: Copy = ()>: Sized {
    type Error;

    fn entry(self, field: Entry<'field, Scope>) -> Result<Self, Self::Error>;

    fn constant<C: Constant<Scope>>(self) -> Result<Self, Self::Error> {
        self.entry(C::ENTRY)
    }

    fn declared<D: headers::Fields>(
        self,
    ) -> Result<Self, <Self as Sink<'field, Application>>::Error>
    where
        Self: Sink<'field, Application>,
    {
        const { &Group::declared(PhantomData::<D>) }.emit(self)
    }

    /// Breaks after writing the whole group. Continue leaves the sink untouched.
    fn try_group(&mut self, _: &Group<'field, Scope>) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn field(
        self,
        name: Lower<&'field [u8], Scope>,
        value: Value<&'field [u8]>,
    ) -> Result<Self, Self::Error> {
        self.entry(Entry::new(name, value))
    }

    fn encoded_with<E: Encode>(
        self,
        name: Lower<&'field [u8], Scope>,
        value: E,
        indexing: Indexing,
    ) -> Result<Self, Self::Error>;

    /// Emits a newly generated value with indexing permitted.
    fn generated<E: Encode>(
        self,
        name: Lower<&'field [u8], Scope>,
        value: E,
    ) -> Result<Self, Self::Error> {
        self.encoded_with(name, value, Indexing::Allowed)
    }
}

/// Borrows and synchronously emits one semantic field plan.
pub trait Source<Scope: Copy = ()> {
    const GROUP: Option<&'static Group<'static>> = None;
    const RESPONSE: Option<(Entry<'static>, &'static Group<'static>)> = None;
    const SECTION_SIZE: Option<usize> = None;
    const EXACT_SECTION: Option<ListSize<Self, Scope>> = None;

    fn dates(&self) -> impl Iterator<Item = &[u8; date::Stamp::LEN]> {
        iter::empty()
    }

    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error>;
}

/// HTTP/2 and HTTP/3 fields prefixed by the selected status.
pub struct Response<F, S = [u8; 3]> {
    status: S,
    fields: F,
}

impl<F> Response<F> {
    pub const fn new(status: status::Code, fields: F) -> Self {
        Self {
            status: status.as_bytes(),
            fields,
        }
    }

    pub(super) fn declared<S: status::Constant>(fields: F) -> Response<F, PhantomData<fn() -> S>> {
        Response {
            status: PhantomData,
            fields,
        }
    }
}

impl<F: Source<Application>, S> Response<F, S> {
    const STATUS_SIZE: usize = b":status".len() + 3 + dynamic::ENTRY_OVERHEAD;
    const SIZE: Option<usize> = match F::SECTION_SIZE {
        Some(fields) => fields.checked_add(Self::STATUS_SIZE),
        None => None,
    };
    const EXACT: Option<ListSize<Self, ()>> = match F::EXACT_SECTION {
        Some(fields) => ListSize::measured(fields.size().checked_add(Self::STATUS_SIZE)),
        None => None,
    };
}

impl<F: Source<Application>> Source for Response<F> {
    const SECTION_SIZE: Option<usize> = Self::SIZE;
    const EXACT_SECTION: Option<ListSize<Self, ()>> = Self::EXACT;

    fn emit<'field, Out: Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.fields
            .emit(sink.entry(Entry::pseudo(Pseudo::Status, Value(&self.status)))?)
    }
}

impl<F, S: status::Constant> Constant for Response<F, PhantomData<fn() -> S>> {
    const ENTRY: Entry<'static> =
        Entry::pseudo(Pseudo::Status, Value(&const { S::CODE.as_bytes() }));
}

impl<F: Source<Application>, S: status::Constant> Source for Response<F, PhantomData<fn() -> S>> {
    const RESPONSE: Option<(Entry<'static>, &'static Group<'static>)> = match F::GROUP {
        Some(fields) => Some((Self::ENTRY, fields)),
        None => None,
    };
    const SECTION_SIZE: Option<usize> = Self::SIZE;
    const EXACT_SECTION: Option<ListSize<Self, ()>> = Self::EXACT;

    fn emit<'field, Out: Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.fields.emit(sink.constant::<Self>()?)
    }
}

/// Borrows the exact bytes of a typed outgoing field value.
pub trait AsValue {
    fn as_value(&self) -> Value<&[u8]>;
}

impl<T: storage::Bytes> AsValue for Value<T> {
    fn as_value(&self) -> Value<&[u8]> {
        Value(self.0.as_bytes())
    }
}

impl<T: storage::Bytes> Encode for Value<T> {
    fn encoded_len(&self) -> usize {
        self.as_bytes().len()
    }

    fn try_write<W: write::Sink>(self, out: &mut W) -> Result<(), W::Error> {
        let Self(owner) = self;
        out.write_slice(owner.as_bytes())
    }
}

impl<Scope: Copy, S: Source<Scope> + ?Sized> Source<Scope> for &S {
    const GROUP: Option<&'static Group<'static>> = S::GROUP;
    const RESPONSE: Option<(Entry<'static>, &'static Group<'static>)> = S::RESPONSE;
    const SECTION_SIZE: Option<usize> = S::SECTION_SIZE;
    const EXACT_SECTION: Option<ListSize<Self, Scope>> = match S::EXACT_SECTION {
        Some(section) => ListSize::measured(Some(section.size())),
        None => None,
    };

    fn dates(&self) -> impl Iterator<Item = &[u8; date::Stamp::LEN]> {
        (**self).dates()
    }

    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        (**self).emit(sink)
    }
}

impl<Scope: Copy, A: Source<Scope>, B: Source<Scope>> Source<Scope> for (A, B) {
    const SECTION_SIZE: Option<usize> = match (A::SECTION_SIZE, B::SECTION_SIZE) {
        (Some(first), Some(second)) => first.checked_add(second),
        _ => None,
    };

    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        let sink = self.0.emit(sink)?;
        self.1.emit(sink)
    }
}

impl<Scope: Copy> Source<Scope> for Option<Entry<'_, Scope>> {
    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.as_slice().emit(sink)
    }
}

impl<Scope: Copy> Source<Scope> for [Entry<'_, Scope>] {
    fn emit<'field, Out: Sink<'field, Scope>>(
        &'field self,
        mut sink: Out,
    ) -> Result<Out, Out::Error> {
        for field in self {
            sink = sink.entry(*field)?;
        }
        Ok(sink)
    }
}

impl<Scope: Copy, const N: usize> Source<Scope> for [Entry<'_, Scope>; N] {
    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.as_slice().emit(sink)
    }
}

impl<Scope: Copy> Source<Scope> for Vec<Entry<'_, Scope>> {
    fn emit<'field, Out: Sink<'field, Scope>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        self.as_slice().emit(sink)
    }
}

impl<Scope: Copy> Source<Scope> for Copied<slice::Iter<'_, Entry<'_, Scope>>> {
    fn emit<'field, Out: Sink<'field, Scope>>(
        &'field self,
        mut sink: Out,
    ) -> Result<Out, Out::Error> {
        for field in self.clone() {
            sink = sink.entry(field)?;
        }
        Ok(sink)
    }
}

impl<Scope: Copy> Source<Scope> for slice::Iter<'_, Entry<'_, Scope>> {
    fn emit<'field, Out: Sink<'field, Scope>>(
        &'field self,
        mut sink: Out,
    ) -> Result<Out, Out::Error> {
        for field in self.clone() {
            sink = sink.entry(*field)?;
        }
        Ok(sink)
    }
}

impl Source<Application> for () {
    const SECTION_SIZE: Option<usize> = Some(0);

    fn emit<'field, Out: Sink<'field, Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        Ok(sink)
    }
}

pub(super) fn trim_ows_start(mut value: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    value
}

pub(super) fn trim_ows_end(mut value: &[u8]) -> &[u8] {
    while let [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    value
}

impl Error {
    pub fn trim_ows(value: &[u8]) -> &[u8] {
        trim_ows_end(trim_ows_start(value))
    }

    pub const fn is_name_byte(byte: u8) -> bool {
        byte.is_ascii_alphanumeric()
            | (byte == b'!')
            | (byte.wrapping_sub(b'#') <= b'\'' - b'#')
            | (byte.wrapping_sub(b'*') <= b'+' - b'*')
            | (byte.wrapping_sub(b'-') <= b'.' - b'-')
            | (byte.wrapping_sub(b'^') <= b'`' - b'^')
            | (byte == b'|')
            | (byte == b'~')
    }

    const fn check(bytes: &[u8]) -> Result<(), Self> {
        let mut index = 0;
        while index < bytes.len() {
            let byte = bytes[index];
            if !Self::is_text(byte) {
                return Err(Self::InvalidByte { index, byte });
            }
            index += 1;
        }
        Ok(())
    }

    pub const fn is_text(byte: u8) -> bool {
        ((byte >= 0x20) & (byte != 0x7f)) | (byte == b'\t')
    }
}

/// One admitted HTTP field whose borrowed bytes cannot change during emission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Entry<'a, Scope = ()>(record::Entry<'a>, PhantomData<fn() -> Scope>);

/// A pseudo-field supported by HTTP/2 and HTTP/3.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pseudo {
    Method,
    Scheme,
    Authority,
    Path,
    Protocol,
    Status,
}

impl<'a> Entry<'a> {
    pub const fn fixed_len<const N: usize>() -> Self {
        let digits = &const { numbers::decimal_length(N) };
        Entry::from_record(record::Entry::new(
            head::Name::ContentLength.wire(),
            digits.0.split_at(digits.1).1,
        ))
    }

    const fn from_record(field: record::Entry<'a>) -> Self {
        Self(field, PhantomData)
    }

    pub const fn pseudo(name: Pseudo, value: Value<&'a [u8]>) -> Self {
        let name = match name {
            Pseudo::Method => b":method".as_slice(),
            Pseudo::Scheme => b":scheme".as_slice(),
            Pseudo::Authority => b":authority".as_slice(),
            Pseudo::Path => b":path".as_slice(),
            Pseudo::Protocol => b":protocol".as_slice(),
            Pseudo::Status => b":status".as_slice(),
        };
        Self::from_record(record::Entry::new(name, value.0))
    }
}

impl<'a, Scope> Entry<'a, Scope> {
    pub const fn new(name: Lower<&'a [u8], Scope>, value: Value<&'a [u8]>) -> Self {
        Self(record::Entry::new(name.get(), value.0), PhantomData)
    }

    pub const fn with_index(self, indexing: Indexing) -> Self {
        Self(self.0.with_index(indexing), PhantomData)
    }

    pub const fn name(self) -> &'a [u8] {
        self.0.name
    }

    pub const fn value(self) -> Value<&'a [u8]> {
        Value(self.0.value)
    }

    pub const fn as_record(&self) -> record::Entry<'a> {
        self.0
    }
}

impl<'field, S: Sink<'field>> Sink<'field, Application> for S {
    type Error = <S as Sink<'field>>::Error;

    fn constant<C: Constant<Application>>(self) -> Result<Self, <S as Sink<'field>>::Error> {
        <S as Sink<'field>>::constant::<Wire<C>>(self)
    }

    fn declared<D: headers::Fields>(self) -> Result<Self, <S as Sink<'field, Application>>::Error> {
        let _ = const { <D::Lines as headers::Sequence<D>>::GROUP };
        <D::Lines as headers::Sequence<D>>::emit(self)
    }

    fn entry(self, entry: Entry<'field, Application>) -> Result<Self, <S as Sink<'field>>::Error> {
        Sink::entry(self, Entry::from_record(entry.0))
    }

    fn encoded_with<E: Encode>(
        self,
        name: Lower<&'field [u8], Application>,
        value: E,
        indexing: Indexing,
    ) -> Result<Self, <S as Sink<'field>>::Error> {
        Sink::encoded_with(self, name.into_inner(), value, indexing)
    }
}
