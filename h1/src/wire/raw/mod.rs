use crate::{
    View,
    wire::{Failure, InputError, head::Header, recv},
};
use o3::buffer::{
    self,
    bytes::window::Snapshot,
    resident, segments,
    storage::{self, range},
    write::Sink as _,
};
use sark_core::{
    request::{self, Read, Values, Wire, frame::proof},
    route,
};
use sark_http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field::{self, syntax},
        head::{
            self,
            line::{Parts, Request},
        },
    },
    request::Layout,
};
use std::{borrow::Borrow, num::NonZero};

mod chunked;
mod fixed;
mod seal;
pub(crate) use chunked::Borrowed;
pub use chunked::Chunked;
pub use fixed::Fixed;
pub(in crate::wire::raw) use seal::Seal;

#[derive(Clone, Copy)]
pub enum Flow {
    Borrowed,
    Streamed,
}

trait Line {
    fn retained(&self) -> (usize, usize);
}

impl Line for Request<recv::Buffer> {
    fn retained(&self) -> (usize, usize) {
        (self.as_ref().len(), 1)
    }
}

impl Line for Parts {
    fn retained(&self) -> (usize, usize) {
        (0, 0)
    }
}

pub type RouteHeader<R, S, L, A> = Header<
    <S as Storage<R, L>>::Source,
    <S as Storage<R, L>>::Token,
    <R as sark_http::request::Fields>::RawHeaders,
    A,
    <R as route::Schema>::RawParams,
>;

pub trait Storage<R: route::Schema, L>: Seal<L> + Read<R> {
    const CAPTURE_WIRE: bool;

    type Source: Borrow<Parts>
        + Borrow<L>
        + From<Request<recv::Buffer>>
        + for<'a, 'b, 'p> TryFrom<
            (&'a Request<&'b [u8], &'p Parts>, NonZero<usize>),
            Error = Self::CaptureError,
        >;
    type Token: Default;
    type CaptureError: Into<storage::AllocError>;
    type Owner;

    fn append<'a>(
        source: &mut <Self as Storage<R, L>>::Source,
        input: &'a [u8],
    ) -> Result<&'a [u8], storage::AllocError>;

    fn field<'a, E>(
        source: &'a <Self as Storage<R, L>>::Source,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>>;

    fn pending<E>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, E>>;

    fn resume<A: head::Admission, const NEGOTIATE: bool>(
        header: &mut RouteHeader<R, Self, L, A>,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<R::Error, A::Error>> {
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = Self::append(&mut header.source, prefix).map_err(head::Error::Storage)?;
        let mut offset = header
            .cursor
            .next()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        let version = Borrow::<Parts>::borrow(&header.source).version();
        loop {
            let unread = prefix.get(offset..).unwrap_or_default();
            match header.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    offset = line.wire_end() - base;
                    let wire = Self::field::<A::Error>(
                        &header.source,
                        &mut header.token,
                        prefix,
                        base,
                        &line,
                    )?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    entry.apply::<R, A, NEGOTIATE>(
                        &mut header.raw,
                        &mut header.admission,
                        &mut header.canonical,
                        &mut header.flags,
                        version,
                    )?;
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    Self::pending::<A::Error>(
                        &mut header.token,
                        prefix,
                        base,
                        header.cursor.field_start(),
                    )?;
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }

    fn retained(source: &<Self as Storage<R, L>>::Source, token: &Self::Token) -> (usize, usize);
    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(Self::Owner, Option<segments::raw::Data<'d>>), Failure>;

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<Self::Owner, Failure>;

    /// # Safety
    /// Layout and fields must describe the exact retained wire owner.
    unsafe fn owned(
        owner: Self::Owner,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure>;
}

impl<R: route::Schema, L: Line> Storage<R, L> for Wire
where
    Request<recv::Buffer>: Borrow<L>,
{
    const CAPTURE_WIRE: bool = true;

    type Source = Request<recv::Buffer>;
    type Token = ();
    type CaptureError = storage::AllocError;
    type Owner = storage::Shared;

    fn append<'a>(
        source: &mut Request<recv::Buffer>,
        input: &'a [u8],
    ) -> Result<&'a [u8], storage::AllocError> {
        let prefix = head::through_end(source.as_ref(), input).unwrap_or(input);
        source.write_slice(prefix)?;
        Ok(prefix)
    }

    fn field<'a, E>(
        source: &'a Request<recv::Buffer>,
        _: &'a mut (),
        _: &'a [u8],
        _: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, E>> {
        source
            .as_ref()
            .get(line.start()..line.wire_end())
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))
    }

    fn pending<E>(
        _: &mut (),
        _: &[u8],
        _: usize,
        _: usize,
    ) -> Result<(), head::Error<R::Error, E>> {
        Ok(())
    }

    fn retained(source: &Request<recv::Buffer>, _: &()) -> (usize, usize) {
        (source.as_ref().len(), 1)
    }

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(storage::Shared, Option<segments::raw::Data<'d>>), Failure> {
        let hold = input.try_prefix(consumed).map_err(Failure::Input)?;
        let (head, tail) = buffer::raw::Segment::try_split(hold, start)
            .map_err(|rejected| Failure::Bind(request::BindError::Retain(rejected.0)))?;
        let body = match tail {
            Some(tail) => {
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(tail))
            }
            None => None,
        };
        Ok((head, body))
    }

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<storage::Shared, Failure> {
        let range = 0..len.get() as usize;
        match source.try_get(range.clone()) {
            Ok(Some(owner)) => Ok(owner),
            Ok(None) => Err(Failure::Input(InputError::Range(range::Error::new(
                range,
                source.len(),
            )))),
            Err(error) => Err(Failure::Input(InputError::Share(error))),
        }
    }

    unsafe fn owned(
        owner: storage::Shared,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure> {
        // SAFETY: the caller transferred the unchanged admitted head owner.
        unsafe { request::raw::Parsed::try_bind(owner, layout, params, raw) }
            .map_err(|rejected| Failure::Bind(rejected.discard()))
    }
}

impl<R, L, T, E> Storage<R, L> for Values<T>
where
    E: Into<storage::AllocError>,
    R: route::Schema<Frame = proof::Maybe, RawParams = ()>,
    T: From<R::RawHeaders> + Copy,
    L: Line + Borrow<Parts> + From<Request<recv::Buffer>>,
    for<'a, 'b, 'p> L: TryFrom<(&'a Request<&'b [u8], &'p Parts>, NonZero<usize>), Error = E>,
{
    const CAPTURE_WIRE: bool = false;

    type Source = L;
    type Token = Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>;
    type CaptureError = E;
    type Owner = ();

    fn append<'a>(_: &mut L, input: &'a [u8]) -> Result<&'a [u8], storage::AllocError> {
        Ok(input)
    }

    fn field<'a, A>(
        _: &'a L,
        token: &'a mut Self::Token,
        input: &'a [u8],
        base: usize,
        line: &field::Line,
    ) -> Result<&'a [u8], head::Error<R::Error, A>> {
        let end = line
            .wire_end()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        if line.start() < base {
            let suffix = input
                .get(..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
            token.write_slice(suffix).map_err(head::Error::Storage)?;
            Ok(<Self::Token as AsRef<[u8]>>::as_ref(token))
        } else {
            token.clear();
            let start = line.start() - base;
            input
                .get(start..end)
                .ok_or(head::Error::Syntax(syntax::Error::Invalid))
        }
    }

    fn pending<A>(
        token: &mut Self::Token,
        input: &[u8],
        base: usize,
        start: usize,
    ) -> Result<(), head::Error<R::Error, A>> {
        let offset = if start >= base {
            token.clear();
            start - base
        } else {
            0
        };
        let suffix = input
            .get(offset..)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        token.write_slice(suffix).map_err(head::Error::Storage)
    }

    fn retained(source: &L, token: &Self::Token) -> (usize, usize) {
        let (bytes, chunks) = Line::retained(source);
        let pending = token.as_ref().len();
        (bytes + pending, chunks + usize::from(pending != 0))
    }

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<((), Option<segments::raw::Data<'d>>), Failure> {
        let body = input
            .try_get(start..consumed)
            .map_err(|error| Failure::Input(InputError::Range(error)))?
            .try_retain()
            .map_err(Failure::Input)?;
        let body = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(body));
        Ok(((), body))
    }

    fn shared(_: &storage::Shared, _: NonZero<u32>) -> Result<(), Failure> {
        Ok(())
    }

    unsafe fn owned(_: (), _: Layout, _: (), raw: R::RawHeaders) -> Result<T, Failure> {
        Ok(T::from(raw))
    }
}
