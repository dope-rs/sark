use std::mem;

use o3::buffer::write::{self, Init as _, consume, measured::Plan};
use sark_core::http::{
    field::date::Value,
    h1::{
        field,
        head::{line, request::Coding},
    },
    payload::response::{
        Content,
        dispatch::{Emit, route::PolicyOf},
        headers,
    },
};

use crate::wire::head::Connection;

pub(in crate::wire) mod consts;
pub mod framing;
pub(in crate::wire) mod sealed;
mod writer;

pub(in crate::wire) use writer::StatusLine;
pub use writer::Writer;

pub trait Count: Copy + Default {
    fn add(&mut self, added: usize) -> Result<(), Error>;
}

impl Count for () {
    fn add(&mut self, _: usize) -> Result<(), Error> {
        Ok(())
    }
}

impl Count for bool {
    fn add(&mut self, added: usize) -> Result<(), Error> {
        *self |= added != 0;
        Ok(())
    }
}

impl Count for usize {
    fn add(&mut self, added: usize) -> Result<(), Error> {
        *self = self.checked_add(added).ok_or(Error::EncodingOverflow {
            current: usize::MAX,
        })?;
        Ok(())
    }
}

fn count_field<C: Count>(total: &mut C, name: &[u8]) -> Result<(), Error> {
    if headers::Group::<headers::Application>::is_encoding(name) {
        total.add(1)?;
    }
    Ok(())
}

/// Request semantics and persistence retained until the corresponding response is emitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    version: Version,
    coding: Coding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Version {
    Ten,
    TenKeepAlive,
    Eleven,
    ElevenClose,
}

impl Version {
    const fn new(version: line::Version, keep: bool) -> Self {
        match (version, keep) {
            (line::Version::Ten, true) => Self::TenKeepAlive,
            (line::Version::Ten, false) => Self::Ten,
            (line::Version::Eleven, true) => Self::Eleven,
            (line::Version::Eleven, false) => Self::ElevenClose,
        }
    }
}

impl Context {
    /// Appends a declared identity response when its content is allowed and the whole reply fits.
    pub fn declared<'req, 'd, P: PolicyOf, D, R: Emit<'req, 'd, D>>(
        self,
        date: <P::Stamp as Value>::Bytes<'_>,
        mut out: write::raw::Slice<'_, &mut usize>,
    ) -> Option<usize> {
        let (status, prefix, body) = R::DECLARED?.parts();
        if Content::new(const { P::METHOD }, status.as_u16()) != Content::Allowed {
            return None;
        }
        let (version, conn) = self.wire();
        let line = (version.as_bytes(), prefix);
        let head = (line, (!conn.is_empty()).then_some(conn));
        let [policy, stamp, end] = sealed::tail::<P>(date);
        let tail = ((policy, stamp), (end, body));
        out.try_init(Plan::try_new((head, tail)).ok()?).ok()?;
        Some(body.len())
    }

    pub const fn new(version: line::Version) -> Self {
        Self {
            version: match version {
                line::Version::Ten => Version::Ten,
                line::Version::Eleven => Version::Eleven,
            },
            coding: Coding::Plain,
        }
    }

    pub const fn admitted(version: line::Version, conn: field::Connection, coding: Coding) -> Self {
        Self {
            version: Version::new(version, conn.can_persist(version)),
            coding,
        }
    }

    pub const fn coding(self) -> Coding {
        self.coding
    }

    pub const fn version(self) -> line::Version {
        self.wire().0
    }

    pub const fn persist(mut self, conn: Connection) -> Self {
        self.version = Version::new(self.version(), matches!(conn, Connection::KeepAlive));
        self
    }

    pub const fn connection(self) -> Connection {
        match self.version {
            Version::Ten | Version::ElevenClose => Connection::Close,
            Version::TenKeepAlive | Version::Eleven => Connection::KeepAlive,
        }
    }

    pub(in crate::wire) const fn persistence(&self) -> &[u8] {
        self.wire().1
    }

    pub(in crate::wire) const fn wire(&self) -> (line::Version, &[u8]) {
        match self.version {
            Version::Ten => (line::Version::Ten, &[]),
            Version::TenKeepAlive => (line::Version::Ten, consts::KEEP_ALIVE),
            Version::Eleven => (line::Version::Eleven, &[]),
            Version::ElevenClose => (line::Version::Eleven, consts::CLOSE),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    PlanOverflow { current: usize, added: usize },
    WriteOverflow { current: usize, added: usize },
    EncodingOverflow { current: usize },
    WriteCapacity { required: usize, actual: usize },
    ValueCapacity(consume::Error),
    HeadLength { expected: usize, actual: usize },
}

const _: () = {
    assert!(mem::size_of::<Context>() == 2);
    assert!(mem::size_of::<Error>() <= 3 * mem::size_of::<usize>());
};
