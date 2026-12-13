use std::{convert::Infallible, mem::size_of};

use dope::manifold::network::listener::conn::write::End;
use o3::buffer::{self, bytes::window::Snapshot, write::Sink as _};
use sark_core::http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field::{self, syntax},
        head::{self, line, request::Fields},
    },
    payload::response::Method,
};

use crate::http::codec::canned;
use crate::wire::parsing::{Reason, Rejection};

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

type Error = head::Error<Infallible, Infallible>;

pub struct Cold {
    source: line::Summary,
    token: Snapshot<{ MAX_HEADER_LINE_BYTES + 2 }>,
    canonical: Fields,
    cursor: field::Cursor,
    method: Method,
}

impl Cold {
    pub fn read(&mut self, input: &[u8], base: usize) -> Result<Option<field::End>, Error> {
        let end = self.scan(input, base)?;
        if end.is_none() {
            let start = self.cursor.field_start();
            let offset = if start >= base {
                self.token.clear();
                start - base
            } else {
                0
            };
            let suffix = input
                .get(offset..)
                .ok_or(Error::Syntax(syntax::Error::Invalid))?;
            self.token.write_slice(suffix).map_err(Error::Storage)?;
        }
        Ok(end)
    }

    pub fn finish(self) -> Result<(), Error> {
        drop(self.token);
        self.canonical
            .transition(self.method, self.source.version())
            .map_err(Error::Method)?;
        self.canonical
            .admit_parts(&self.source)
            .map_err(Error::Target)?;
        Ok(())
    }

    fn scan(&mut self, input: &[u8], base: usize) -> Result<Option<field::End>, Error> {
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
                    let end = line
                        .wire_end()
                        .checked_sub(base)
                        .ok_or(Error::Syntax(syntax::Error::Invalid))?;
                    let wire = if line.start() < base {
                        let suffix = prefix
                            .get(..end)
                            .ok_or(Error::Syntax(syntax::Error::Invalid))?;
                        self.token.write_slice(suffix).map_err(Error::Storage)?;
                        self.token.as_ref()
                    } else {
                        self.token.clear();
                        prefix
                            .get(line.start() - base..end)
                            .ok_or(Error::Syntax(syntax::Error::Invalid))?
                    };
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
    ) -> Result<Self, Error> {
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
}
