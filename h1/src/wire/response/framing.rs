use std::fmt::NumBuffer;

use sark_http::{
    field,
    h1::{
        codec::numbers::Wire as _,
        head::response::Server,
    },
    payload::response::{Content, headers, status},
};

use crate::wire::response::{Context, Error, Writer, consts, writer::Measure};

pub trait Framing {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error>;
}

pub struct Length(pub u64);

#[derive(Clone, Copy)]
pub enum Empty {
    Unframed,
    Zero,
}

impl Empty {
    pub(in crate::wire) fn omission(content: Content) -> Option<Self> {
        match content {
            Content::Forbidden | Content::Suppressed => Some(Self::Unframed),
            Content::Empty => Some(Self::Zero),
            _ => None,
        }
    }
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
        out.put_parts([
            consts::CONTENT_LENGTH,
            self.0.format_into(&mut NumBuffer::new()).as_bytes(),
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
        policy: crate::route::Policy,
        date: Option<&[u8; 29]>,
    ) -> Result<(usize, usize), Error> {
        let mut measure = Measure::default();
        headers.emit(&mut measure)?;
        measure.add(Writer::status_len::<Status>(status))?;
        measure.add(Self::WIRE_LEN)?;
        measure.add(response.connection_field().len())?;
        measure.add(policy.vary().len())?;
        match policy.server {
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
