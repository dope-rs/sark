use std::{borrow::Borrow, convert::Infallible, mem::size_of};

use dope::manifold::network::listener::conn::write::End;
use o3::buffer::{self, bytes::window::Snapshot};
use sark_core::request::Values;
use sark_http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field,
        head::{self, line, request::Fields},
    },
    payload::response::Method,
};

use crate::wire;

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
        loop {
            let offset = self.cursor.next() - base;
            let unread = match prefix.get(offset..) {
                Some(bytes) => bytes,
                None => &[],
            };
            match self.cursor.read(unread).map_err(head::Error::Syntax)? {
                field::Progress::Field(line) => {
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
