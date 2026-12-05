//! HTTP/1 endpoint routing.

use std::mem;

use sark_http::h1::head::response::{Date, Server};

/// HTTP/1-only response policy selected after routing.
#[derive(Clone, Copy)]
pub struct Policy {
    pub mode: Mode,
    pub date: Date,
    pub server: Server,
}

impl Policy {
    pub const fn new(mode: Mode, date: Date, server: Server) -> Self {
        Self { mode, date, server }
    }

    pub(crate) const fn is_required(&self) -> bool {
        matches!(self.mode, Mode::RequiredGzip)
    }

    pub(crate) const fn vary(&self) -> &[u8] {
        match self.mode {
            Mode::Plain => b"",
            Mode::Gzip | Mode::RequiredGzip => b"vary: Accept-Encoding\r\n",
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Mode {
    Plain,
    Gzip,
    RequiredGzip,
}

const _: () = assert!(mem::size_of::<Policy>() == 3 * mem::size_of::<bool>());

#[doc(hidden)]
pub trait PolicyOf {
    const POLICY: Policy;
}
