use o3::buffer::{storage, write::Split};
use sark_http::{
    field,
    payload::response::{Encode, headers::Application, status::Code},
};
use crate::wire::{
    output::{Error, Headers},
    response::{self, Writer, framing::{self, Framing as _}},
};

pub fn emit_fields(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Code,
    fields: &impl field::Source<Application>,
) -> Result<usize, response::Error> {
    out.put_status(date.response.version(), status)?;
    out.fields(fields)
}

pub fn emit_tail(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    len: usize,
) -> Result<(), response::Error> {
    framing::Length(len).write(out)?;
    out.end_head(date.response, date.value, date.server, date.dated)
}

pub struct Pending<'writer, 'out, 'date, 'field, H> {
    split: Split<'writer, 'out, &'out mut usize>,
    date: Headers<'date>,
    fields: &'field H,
    status: Code,
    encodings: usize,
}

pub fn emit_head<H: field::Source<Application>, C: response::Count>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Code,
    fields: &H,
    len: usize,
) -> Result<(usize, C), response::Error> {
    emit_framed_head(out, date, status, fields, framing::Length(len))
}

pub fn emit_framed_head<
    H: field::Source<Application>,
    F: framing::Framing,
    C: response::Count,
>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Code,
    fields: &H,
    frame: F,
) -> Result<(usize, C), response::Error> {
    let head = response::Head {
        response: date.response,
        status,
        headers: fields,
        framing: frame,
    };
    let count = head.emit(out, date.value, date.server, date.dated)?;
    Ok((out.len(), count))
}

impl<'writer, 'out, 'date, 'field, H: field::Source<Application>>
    Pending<'writer, 'out, 'date, 'field, H>
{
    pub fn try_place(
        out: &'writer mut Writer<'out>,
        date: Headers<'date>,
        status: Code,
        fields: &'field H,
        max: usize,
    ) -> Result<Option<Self>, Error> {
        let (head, encodings) =
            framing::Padded::plan(date.response, status, fields, date.server, date.dated)?;
        let Ok(split) = out.try_split(head, max) else {
            head.checked_add(max).ok_or(response::Error::PlanOverflow {
                current: head,
                added: max,
            })?;
            return Ok(None);
        };
        Ok(Some(Self { split, date, fields, status, encodings }))
    }

    pub fn encode(&mut self, body: impl Encode) -> Result<usize, Error> {
        let mut out = self.split.body();
        body.encode(&mut out).map_err(storage::BuildError::Build)?;
        Ok(out.len())
    }

    pub const fn encodings(&self) -> usize {
        self.encodings
    }

    pub fn body(&mut self) -> &[u8] {
        self.split.body().into_mut()
    }

    pub fn finish<C: response::Count>(mut self) -> Result<C, response::Error> {
        let body = self.split.body().len();
        let head = response::Head {
            response: self.date.response,
            status: self.status,
            headers: self.fields,
            framing: framing::Padded(body),
        };
        let mut writer = Writer::exact(self.split.head());
        let encoded = head.emit::<C>(
            &mut writer, self.date.value, self.date.server, self.date.dated,
        )?;
        self.split.try_commit().map_err(|error| {
            let (expected, actual) = error.into_parts();
            response::Error::HeadLength { expected: expected.get(), actual }
        })?;
        Ok(encoded)
    }
}
