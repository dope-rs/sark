use o3::{base::num::bounded, buffer::write::Digits};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::{
        self,
        date::{Stamp, Value},
    },
    h1::CONTENT_LENGTH,
    payload::response::{Content, headers, status::Code},
};

use crate::wire::response::{Context, Error, Writer, consts, sealed, writer::Measure};

pub trait Framing {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error>;
}

pub struct Length<const SHORT: bool = false>(pub(in crate::wire) Digits<SHORT>);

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
            Self::Zero => Length::new(0).write(out),
        }
    }
}

impl<const SHORT: bool> Framing for Length<SHORT> {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        write_length(out, &self.0)
    }
}

fn write_length<const SHORT: bool, const PAD: bool>(
    out: &mut Writer<'_>,
    digits: &Digits<SHORT, PAD>,
) -> Result<(), Error> {
    if digits
        .try_group(&mut out.reborrow(), [CONTENT_LENGTH], [consts::CRLF])
        .is_ok()
    {
        return Ok(());
    }
    out.put(CONTENT_LENGTH)?;
    out.init(digits)?;
    out.put(consts::CRLF)
}

impl Length {
    pub fn new(value: u64) -> Self {
        Self(Digits::new(value))
    }

    pub(in crate::wire) fn bounded<const MIN: u32, const MAX: u32>(
        value: bounded::raw::U32<MIN, MAX>,
    ) -> Self {
        Self(Digits::from_bounded(value))
    }
}

impl Length<true> {
    pub(in crate::wire) fn short(value: bounded::raw::U32<0, 99>) -> Self {
        Self(Digits::short(value))
    }
}

pub(in crate::wire) struct Padded(pub(in crate::wire) usize);

impl Padded {
    const WIRE_LEN: usize =
        CONTENT_LENGTH.len() + Digits::padded(0).width().get() + consts::CRLF.len();

    pub(in crate::wire) fn plan<P, H>(
        response: Context,
        status: Code,
        headers: &H,
    ) -> Result<(usize, usize), Error>
    where
        P: PolicyOf,
        H: field::Source<headers::Application>,
    {
        let conn = response.persistence().len();
        let fixed = const { sealed::extent::<P>(Self::WIRE_LEN, 0) };
        if let Some(group) = const { H::GROUP } {
            return Ok((
                fixed + group.wire().len() + Writer::status_len(status) + conn,
                group.encodings(),
            ));
        }
        let mut measure = Measure::default();
        headers.emit(&mut measure)?;
        let status = Writer::status_len(status);
        if let Some(len) = measure.len.checked_add(status + conn + fixed) {
            return Ok((len, measure.encodings));
        }
        measure.add(status)?;
        measure.add(Self::WIRE_LEN)?;
        measure.add(conn)?;
        measure.add(const { consts::vary(&P::POLICY).len() })?;
        if const { P::Stamp::PRESENT } {
            measure.add(consts::DATE.len())?;
            measure.add(Stamp::LEN)?;
            measure.add(consts::CRLF.len())?;
        }
        measure.add(consts::CRLF.len())?;
        Ok((measure.len, measure.encodings))
    }
}

impl Framing for Padded {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        write_length(out, &Digits::padded(self.0))
    }
}

pub struct Chunked;

impl Framing for Chunked {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        out.put(consts::CHUNKED)
    }
}
