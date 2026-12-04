use std::mem;

use o3::buffer::write::consume;
use sark_http::{
    h1::head::{line, request::Coding},
    payload::response::Method,
};

use crate::wire::head::Connection;

pub(in crate::wire) mod consts;
pub mod framing;
mod writer;

pub use writer::Writer;

pub trait Count: Copy + Default {
    fn add(&mut self) -> Result<(), Error>;
}

impl Count for () {
    fn add(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl Count for bool {
    fn add(&mut self) -> Result<(), Error> {
        *self = true;
        Ok(())
    }
}

impl Count for usize {
    fn add(&mut self) -> Result<(), Error> {
        let current = *self;
        *self = current
            .checked_add(1)
            .ok_or(Error::EncodingOverflow { current })?;
        Ok(())
    }
}

fn count_field<C: Count>(total: &mut C, name: &[u8]) -> Result<(), Error> {
    if name == b"content-encoding" {
        total.add()?;
    }
    Ok(())
}

/// Request semantics and persistence retained until the corresponding response is emitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    method: Method,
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

impl Context {
    pub const fn new(method: Method, version: line::Version) -> Self {
        Self {
            method,
            version: match version {
                line::Version::Ten => Version::Ten,
                line::Version::Eleven => Version::Eleven,
            },
            coding: Coding::Plain,
        }
    }

    pub const fn method(self) -> Method {
        self.method
    }

    pub const fn with_coding(mut self, coding: Coding) -> Self {
        self.coding = coding;
        self
    }

    pub const fn coding(self) -> Coding {
        self.coding
    }

    pub const fn version(self) -> line::Version {
        match self.version {
            Version::Ten | Version::TenKeepAlive => line::Version::Ten,
            Version::Eleven | Version::ElevenClose => line::Version::Eleven,
        }
    }

    pub const fn with_connection(mut self, connection: Connection) -> Self {
        self.version = match (self.version(), connection) {
            (line::Version::Ten, Connection::KeepAlive) => Version::TenKeepAlive,
            (line::Version::Ten, Connection::Close) => Version::Ten,
            (line::Version::Eleven, Connection::KeepAlive) => Version::Eleven,
            (line::Version::Eleven, Connection::Close) => Version::ElevenClose,
        };
        self
    }

    pub const fn connection(self) -> Connection {
        match self.version {
            Version::Ten | Version::ElevenClose => Connection::Close,
            Version::TenKeepAlive | Version::Eleven => Connection::KeepAlive,
        }
    }

    pub(in crate::wire) const fn connection_field(self) -> &'static [u8] {
        match self.version {
            Version::TenKeepAlive => consts::KEEP_ALIVE,
            Version::ElevenClose => consts::CLOSE,
            Version::Ten | Version::Eleven => &[],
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
    assert!(mem::size_of::<Context>() == 3);
    assert!(mem::size_of::<Error>() <= 3 * mem::size_of::<usize>());
};
