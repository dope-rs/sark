use std::{borrow::Borrow, convert::Infallible, mem::size_of};

use dope::manifold::network::listener::conn::write::End;
use o3::{
    buffer::{self, bytes::window::Snapshot},
    mem::slot,
};
use sark_core::request::Values;
use sark_http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field::{self, syntax},
        head::{self, line, request::Fields},
    },
    payload::response::Method,
};

use crate::wire::{self, parsing::Rejection, recv};
use sark_http::h1::codec::canned;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Connection {
    KeepAlive,
    Close,
}

impl Connection {
    pub const fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::KeepAlive, Self::KeepAlive) => Self::KeepAlive,
            (Self::KeepAlive | Self::Close, Self::Close) | (Self::Close, Self::KeepAlive) => {
                Self::Close
            }
        }
    }
}

impl From<Connection> for End {
    fn from(value: Connection) -> Self {
        match value {
            Connection::KeepAlive => Self::Open,
            Connection::Close => Self::Close,
        }
    }
}

const _: () = assert!(size_of::<Connection>() == size_of::<bool>());

pub struct Header<S, T, H, A, P, F> {
    pub source: S,
    pub token: T,
    pub raw: H,
    pub admission: A,
    pub canonical: Fields,
    pub flags: F,
    pub cursor: field::Cursor,
    pub params: P,
}

impl<S, T, H, A, P, F> Header<S, T, H, A, P, F>
where
    S: From<line::Request<recv::Buffer>>,
    T: Default,
    H: Default,
    A: head::Admission,
    F: Default,
{
    pub fn try_start<'slot>(
        place: slot::raw::Vacant<'slot, Self>,
        request: line::Request<recv::Buffer>,
        params: P,
    ) -> Result<slot::Occupied<'slot, Self>, head::Error<Infallible, Infallible>> {
        let len = request.as_ref().len();
        if len > A::MAX_BYTES.min(head::MAX_BYTES) {
            return Err(head::Error::Length { len });
        }
        let cursor = field::Cursor::after(&request.request(), 128).map_err(head::Error::Syntax)?;
        Ok(place.insert(Self {
            source: request.into(),
            token: T::default(),
            raw: H::default(),
            admission: A::default(),
            canonical: Fields::default(),
            flags: F::default(),
            cursor,
            params,
        }))
    }
}

pub struct Cold {
    source: line::Parts,
    pub token: Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>,
    canonical: Fields,
    pub cursor: field::Cursor,
    method: Method,
}

impl Cold {
    pub fn read(
        &mut self,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<Infallible, Infallible>> {
        type View = Values<()>;
        let prefix = &input[..input.len().min(head::MAX_BYTES.saturating_sub(base))];
        let mut offset = self
            .cursor
            .next()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        loop {
            let unread = prefix.get(offset..).unwrap_or_default();
            match self.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    offset = line.wire_end() - base;
                    let wire = <View as wire::raw::Storage<(), line::Parts>>::field::<Infallible>(
                        &self.source,
                        &mut self.token,
                        prefix,
                        base,
                        &line,
                    )?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    self.canonical = self
                        .canonical
                        .apply(&entry, self.source.version())
                        .map_err(head::Error::Target)?;
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    <View as wire::raw::Storage<(), line::Parts>>::pending::<Infallible>(
                        &mut self.token,
                        prefix,
                        base,
                        self.cursor.field_start(),
                    )?;
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }

    pub fn try_new<S: buffer::raw::Source, P: Borrow<line::Parts>>(
        request: &line::Request<S, P>,
    ) -> Result<Self, head::Error<Infallible, Infallible>> {
        if request.end() > head::MAX_BYTES {
            return Err(head::Error::Length { len: request.end() });
        }
        let parts = *request.metadata();
        let method = Method::from_bytes(request.method());
        let cursor = field::Cursor::after(request, 128).map_err(head::Error::Syntax)?;
        Ok(Self {
            source: parts,
            token: Default::default(),
            canonical: Default::default(),
            cursor,
            method,
        })
    }

    pub fn rejection<'d, const FRESH: bool>(&mut self, input: &[u8]) -> Option<Rejection<'d>> {
        let base = if FRESH { 0 } else { self.cursor.next() };
        let result = match self.read(input, base) {
            Ok(None) => return None,
            Ok(Some(_)) => self.canonical.try_admit(&self.source, self.method),
            Err(error) => Err(error),
        };
        Some(match result {
            Ok(_) => Rejection::Close(canned::NOT_FOUND),
            Err(error) => Rejection::cold(error),
        })
    }

    pub fn finish(self) -> Result<(), head::Error<Infallible, Infallible>> {
        let Self {
            source,
            token,
            canonical: fields,
            method,
            ..
        } = self;
        drop(token);
        fields
            .transition(method, source.version())
            .map_err(head::Error::Method)?;
        fields
            .admit_parts(source.plan(), source.target_span(), source.version())
            .map_err(head::Error::Target)?;
        Ok(())
    }
}
