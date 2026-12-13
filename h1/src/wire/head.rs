use std::{borrow::Borrow, convert::Infallible, mem::size_of};

use dope::manifold::network::listener::conn::write::End;
use o3::{
    buffer::{self, bytes::window::Snapshot},
    mem::slot,
};
use sark_core::{request::Values, route};
use sark_http::{
    field::head::{Flags, MAX_HEADER_LINE_BYTES},
    h1::{
        field::{self, syntax},
        head::{self, line, request::Fields},
    },
    payload::response::Method,
};

use crate::session::serve;
use crate::wire::{
    parsing::{Reason, Rejection},
    read::Storage,
    recv::BODY_CAPACITY,
};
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

pub struct Header<R: route::Schema, S: Storage<R, L>, L, A> {
    pub source: S::Source,
    pub token: S::Token,
    pub raw: serve::Query<R::RawHeaders>,
    pub admission: A,
    pub canonical: Fields,
    pub flags: Flags,
    pub cursor: field::Cursor,
    pub params: R::RawParams,
}

impl<R, S, L, A> Header<R, S, L, A>
where
    R: route::Schema,
    S: Storage<R, L>,
    A: head::Admission,
{
    pub fn try_start<'slot>(
        place: slot::Vacant<'slot, Self>,
        request: line::Request<Snapshot<BODY_CAPACITY>>,
        params: R::RawParams,
        raw: serve::Query<R::RawHeaders>,
    ) -> Result<slot::Occupied<'slot, Self>, head::Error<Infallible, Infallible>> {
        let len = request.as_ref().len();
        if len > A::MAX_BYTES.min(head::MAX_BYTES) {
            return Err(head::Error::Length { len });
        }
        let cursor = field::Cursor::after(&request.request(), 128).map_err(head::Error::Syntax)?;
        Ok(place.insert(Self {
            source: request.into(),
            token: S::Token::default(),
            raw,
            admission: A::default(),
            canonical: Fields::default(),
            flags: Flags::default(),
            cursor,
            params,
        }))
    }

    pub fn resume<const NEGOTIATE: bool>(
        &mut self,
        input: &[u8],
    ) -> Result<Option<field::End>, head::Error<R::Error, A::Error>> {
        let base = self.cursor.next();
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = S::append(&mut self.source, prefix).map_err(head::Error::Storage)?;
        let mut unread = prefix;
        let version = Borrow::<line::Parts>::borrow(&self.source).version();
        loop {
            match self.cursor.read(&mut unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    let wire =
                        S::field::<A::Error>(&self.source, &mut self.token, prefix, base, &line)?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    entry.apply::<R, A, NEGOTIATE>(
                        &mut self.raw.raw,
                        &mut self.admission,
                        &mut self.canonical,
                        &mut self.flags,
                        version,
                    )?;
                }
                field::Progress::More => {
                    if input.len() > prefix.len() {
                        return Err(head::Error::Length {
                            len: base.saturating_add(input.len()),
                        });
                    }
                    S::pending::<A::Error>(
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
}

pub struct Cold {
    source: line::Summary,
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
        let end = self.scan(input, base)?;
        if end.is_none() {
            <Values<()> as Storage<(), line::Parts>>::pending::<Infallible>(
                &mut self.token,
                input,
                base,
                self.cursor.field_start(),
            )?;
        }
        Ok(end)
    }

    fn scan(
        &mut self,
        input: &[u8],
        base: usize,
    ) -> Result<Option<field::End>, head::Error<Infallible, Infallible>> {
        let prefix = &input[..input.len().min(head::MAX_BYTES.saturating_sub(base))];
        let offset = self
            .cursor
            .next()
            .checked_sub(base)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        let mut unread = prefix
            .get(offset..)
            .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
        loop {
            match self.cursor.read(&mut unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
                    let wire = <Values<()> as Storage<(), line::Parts>>::field::<Infallible>(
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
                    return Ok(None);
                }
                field::Progress::End(end) => return Ok(Some(end)),
            }
        }
    }

    pub fn try_new<S: buffer::raw::Source, P: line::Data>(
        request: &line::Request<S, P>,
    ) -> Result<Self, head::Error<Infallible, Infallible>> {
        if request.end() > head::MAX_BYTES {
            return Err(head::Error::Length { len: request.end() });
        }
        let parts = request.into();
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

    pub fn rejection<'d, P: line::Data>(
        request: &line::Request<&[u8], P>,
    ) -> Option<Rejection<'d>> {
        match Self::try_new(request) {
            Ok(mut header) => header.reject(request.as_ref()),
            Err(error) => Some(Rejection::cold(error)),
        }
    }

    fn reject<'d>(&mut self, input: &[u8]) -> Option<Rejection<'d>> {
        let result = match self.scan(input, 0) {
            Ok(None) => return None,
            Ok(Some(_)) => self
                .canonical
                .try_admit::<_, _, ()>(&self.source, self.method),
            Err(error) => Err(error),
        };
        Some(match result {
            Ok(_) => Rejection::Close(Reason::application(canned::NOT_FOUND)),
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
        fields.admit_parts(&source).map_err(head::Error::Target)?;
        Ok(())
    }
}
