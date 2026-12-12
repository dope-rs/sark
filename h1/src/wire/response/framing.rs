use o3::base::num::bounded;
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::{
        self,
        date::{Stamp, Value},
    },
    h1::{
        CONTENT_LENGTH,
        codec::numbers::{Decimal, Wire as _},
    },
    payload::response::{Content, headers, status::Code},
};
use std::mem::MaybeUninit;

use crate::wire::response::{Context, Error, Writer, consts, sealed, writer::Measure};

pub trait Framing {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error>;
}

pub struct Length<const SHORT: bool = false>(pub(super) Decimal<SHORT>);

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
        if sealed::put_length(&mut out.reborrow(), self).is_ok() {
            return Ok(());
        }
        out.put(CONTENT_LENGTH)?;
        out.init(self.0.digits())?;
        out.put(consts::CRLF)
    }
}

impl Length {
    pub fn new(value: u64) -> Self {
        Self(Decimal::new(value))
    }

    pub(in crate::wire) fn bounded<const MIN: u32, const MAX: u32>(
        value: bounded::raw::U32<MIN, MAX>,
    ) -> Self {
        Self(Decimal::from_bounded(value))
    }
}

impl Length<true> {
    pub(in crate::wire) fn short(value: bounded::raw::U32<0, 99>) -> Self {
        Self(Decimal::short(value))
    }
}

impl<const SHORT: bool> Length<SHORT> {
    pub(in crate::wire) fn width(&self) -> usize {
        CONTENT_LENGTH.len() + self.0.width() + consts::CRLF.len()
    }
}

pub(super) const WIDTH: usize = 20;

pub(in crate::wire) struct Padded(pub(in crate::wire) usize);

impl Padded {
    pub(in crate::wire) const WIRE_LEN: usize = CONTENT_LENGTH.len() + WIDTH + consts::CRLF.len();

    pub(super) fn digits<'a>(&self, target: &'a mut MaybeUninit<[u8; WIDTH]>) -> &'a [u8; WIDTH] {
        let digits = target.write([b'0'; WIDTH]);
        self.0.decimal(digits);
        digits
    }

    pub(in crate::wire) fn plan<P, H>(
        response: Context,
        status: Code,
        headers: &H,
    ) -> Result<(usize, usize, Option<&headers::Group<'_>>), Error>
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
                Some(group),
            ));
        }
        let mut measure = Measure::default();
        headers.emit(&mut measure)?;
        let status = Writer::status_len(status);
        if let Some(len) = measure.len.checked_add(status + conn + fixed) {
            return Ok((len, measure.encodings, None));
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
        Ok((measure.len, measure.encodings, None))
    }
}

impl Framing for Padded {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        let mut digits = MaybeUninit::uninit();
        out.put_parts([CONTENT_LENGTH, self.digits(&mut digits), consts::CRLF])
    }
}

pub struct Chunked;

impl Framing for Chunked {
    fn write(&self, out: &mut Writer<'_>) -> Result<(), Error> {
        out.put(consts::CHUNKED)
    }
}
