use crate::{
    route,
    wire::response::{Context, consts, framing},
};
use sark_http::{
    h1::head::{request::Coding, response::Server},
    payload::{
        compress::Compression,
        response::{Content, status},
    },
};

mod error;
pub mod gzip;
pub mod head;
pub mod raw;
pub use error::Error;

pub enum Mode<'a, C: Compression> {
    Plain,
    Compress { gzip: &'a mut C, required: bool },
}

impl<'a, C: Compression> Mode<'a, C> {
    pub fn new<const OPTIONAL: bool>(mode: route::Mode, coding: Coding, gzip: &'a mut C) -> Self {
        match mode {
            route::Mode::Plain => Self::Plain,
            route::Mode::Gzip if !OPTIONAL => Self::Plain,
            route::Mode::Gzip | route::Mode::RequiredGzip if !coding.gzip() => Self::Plain,
            route::Mode::Gzip => Self::Compress {
                gzip,
                required: false,
            },
            route::Mode::RequiredGzip => Self::Compress {
                gzip,
                required: true,
            },
        }
    }
}

#[derive(Clone, Copy)]
pub struct Headers<'a> {
    pub value: Option<&'a [u8; 29]>,
    pub server: Server,
    pub response: Context,
}

impl<'a> Headers<'a> {
    pub fn declared(self, prefix: &'static [u8], body: &'static [u8]) -> [&'a [u8]; 8] {
        let server = match self.server {
            Server::Include => consts::SERVER,
            Server::Omit => &[],
        };
        let (name, value, end): (&[u8], &[u8], &[u8]) = match self.value {
            Some(date) => (consts::DATE, date, b"\r\n\r\n"),
            None => (&[], &[], consts::CRLF),
        };
        [
            self.response.version().as_bytes(),
            prefix,
            self.response.connection_field(),
            server,
            name,
            value,
            end,
            body,
        ]
    }

    pub fn try_declared<V, C, E>(
        self,
        head: &sark_http::payload::response::declared::Head<V>,
        mode: &Mode<'_, C>,
        mut out: o3::buffer::write::raw::Slice<'_, &mut usize>,
        capture: &mut E,
    ) -> bool
    where
        C: Compression,
        E: sark_core::life::response::Capture<sark_http::payload::response::dispatch::Sync>,
    {
        use o3::buffer::write::Sink as _;
        let (status, prefix, body) = head.parts();
        if !self.response.coding().identity()
            || !matches!(mode, Mode::Plain)
            || Content::new(self.response.method(), status.as_u16()) != Content::Allowed
        {
            return false;
        }
        if out.write_slices(self.declared(prefix, body)).is_err() {
            return false;
        }
        if let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Copied(sark_http::owner::evidence::Copy {
                read: body.len(),
                written: body.len(),
                cause: sark_http::owner::evidence::Cause::Inline,
            });
        }
        true
    }

    pub fn omission<Status: status::Source>(
        self,
        status: Status::Value,
    ) -> Result<Option<framing::Empty>, Error> {
        let status = Status::code(status);
        if status.is_info() {
            return Err(Error::Informational(status));
        }
        Ok(
            match Content::new(self.response.method(), status.as_u16()) {
                Content::Forbidden | Content::Suppressed => Some(framing::Empty::Unframed),
                Content::Empty => Some(framing::Empty::Zero),
                Content::Tunnel => return Err(Error::Tunnel(status)),
                Content::Allowed => None,
            },
        )
    }
}

pub fn identity(response: Context, encoded: bool) -> Result<(), Error> {
    if encoded || response.coding().identity() {
        Ok(())
    } else {
        Err(Error::NotAcceptable(response.coding()))
    }
}
