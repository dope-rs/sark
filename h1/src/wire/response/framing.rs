use std::mem::MaybeUninit;

use sark_http::{
    field,
    h1::{codec::numbers::Wire as _, head::response::Server},
    payload::response::{headers, status},
};

use crate::wire::response::{Context, Error, Writer, consts, writer::Measure};

pub trait Framing {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error>;
}

pub struct Length(pub usize);

#[derive(Clone, Copy)]
pub enum Empty {
    Unframed,
    Zero,
}

impl Framing for Empty {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        match self {
            Self::Unframed => Ok(()),
            Self::Zero => Length(0).write(out),
        }
    }
}

impl Framing for Length {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        let mut buf = [MaybeUninit::uninit(); WIDTH];
        out.put_parts([
            consts::CONTENT_LENGTH,
            self.0.decimal_uninit(&mut buf),
            consts::CRLF,
        ])
    }
}

const WIDTH: usize = 20;

pub(in crate::wire) struct Padded(pub(in crate::wire) usize);

impl Padded {
    const WIRE_LEN: usize = consts::CONTENT_LENGTH.len() + WIDTH + consts::CRLF.len();

    pub(in crate::wire) fn plan<Status: status::Source>(
        response: Context,
        status: Status::Value,
        headers: &impl field::Source<headers::Application>,
        server: Server,
        date: Option<&[u8; 29]>,
    ) -> Result<(usize, usize), Error> {
        let mut measure = Measure::default();
        headers.emit(&mut measure)?;
        measure.add(Writer::status_len::<Status>(status))?;
        measure.add(Self::WIRE_LEN)?;
        measure.add(response.connection_field().len())?;
        match server {
            Server::Omit => {}
            Server::Include => measure.add(consts::SERVER.len())?,
        }
        if date.is_some() {
            measure.add(consts::DATE.len())?;
            measure.add(consts::DATE_LEN)?;
            measure.add(consts::CRLF.len())?;
        }
        measure.add(consts::CRLF.len())?;
        Ok((measure.len, measure.encodings))
    }
}

impl Framing for Padded {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        let mut digits = [b'0'; WIDTH];
        self.0.decimal(&mut digits);
        out.put_parts([consts::CONTENT_LENGTH, &digits, consts::CRLF])
    }
}

pub struct Chunked;

impl Framing for Chunked {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        out.put(consts::CHUNKED)
    }
}
