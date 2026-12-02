use crate::wire::{
    output::Headers,
    response::{
        self, Writer,
        framing::{self, Framing as _},
    },
};
use sark_http::{
    field,
    payload::response::{headers::Application, status},
};

pub fn emit_fields<Status: status::Source>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Status::Value,
    fields: &impl field::Source<Application>,
) -> Result<usize, response::Error> {
    out.put_status::<Status>(date.response.version(), status)?;
    out.fields(fields)
}

pub fn emit_tail(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    len: usize,
) -> Result<(), response::Error> {
    framing::Length(len).write(out)?;
    out.end_head(date.response, date.value, date.server)
}

pub fn emit_head<Status: status::Source, H: field::Source<Application>, C: response::Count>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Status::Value,
    fields: &H,
    len: usize,
) -> Result<C, response::Error> {
    emit_framed_head::<Status, _, _, _>(out, date, status, fields, framing::Length(len))
}

pub fn emit_framed_head<
    Status: status::Source,
    H: field::Source<Application>,
    F: framing::Framing,
    C: response::Count,
>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Status::Value,
    fields: &H,
    frame: F,
) -> Result<C, response::Error> {
    out.put_status::<Status>(date.response.version(), status)?;
    let count = out.fields(fields)?;
    frame.write(out)?;
    out.end_head(date.response, date.value, date.server)?;
    Ok(count)
}
