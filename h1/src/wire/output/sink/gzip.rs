use std::borrow::Borrow;

use super::{
    Error, Headers,
    head::{emit_head, emit_tail},
};
use crate::wire::response::Writer;
use o3::buffer::write;
use sark_http::{
    field,
    payload::{
        compress::{self, Compression},
        response::{headers, status},
    },
};

struct Gzip<'a, H>(&'a H);

const ENTRIES: [headers::Entry<'_>; 2] = [
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"content-encoding")),
        field::literal!(field::Value::try_bytes(b"gzip")),
    ),
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"vary")),
        field::literal!(field::Value::try_bytes(b"Accept-Encoding")),
    ),
];
const FIELDS: headers::Group<'_> = field::literal!(headers::Group::try_new(
    &ENTRIES,
    b"content-encoding: gzip\r\nvary: Accept-Encoding\r\n",
));

impl<H> Borrow<headers::Group<'static>> for Gzip<'_, H> {
    fn borrow(&self) -> &headers::Group<'static> {
        &FIELDS
    }
}

impl<H: field::Source<headers::Application>> field::Source<headers::Application> for Gzip<'_, H> {
    fn emit<'field, Out: field::Sink<'field, headers::Application>>(
        &'field self,
        sink: Out,
    ) -> Result<Out, Out::Error> {
        let sink = self.0.emit(sink)?;
        sink.group(self)
    }
}

pub fn encode(
    gzip: &mut impl Compression,
    bytes: &[u8],
    required: bool,
) -> Result<compress::Output, Error> {
    if required {
        gzip.try_encode(bytes)
            .map(compress::Output::Compressed)
            .map_err(Error::Compression)
    } else {
        Ok(gzip.encode(bytes))
    }
}

pub fn staged_tail<'writer, 'out>(
    out: &'writer mut Writer<'out>,
    date: Headers<'_>,
    len: usize,
) -> Result<write::raw::Stage<'writer, 'out, &'out mut usize>, Error> {
    let base = out.len();
    let mut tail = out.stage();
    emit_tail(&mut Writer::exact(tail.body()), date, len).map_err(|error| match error {
        crate::wire::response::Error::WriteCapacity { required, actual } => {
            crate::wire::response::Error::WriteCapacity {
                required: base + required,
                actual: base + actual,
            }
        }
        crate::wire::response::Error::WriteOverflow { current, added } => {
            crate::wire::response::Error::WriteOverflow {
                current: base + current,
                added,
            }
        }
        error => error,
    })?;
    Ok(tail)
}

pub fn tail(out: &mut Writer<'_>, date: Headers<'_>, len: usize) -> Result<(), Error> {
    out.group(&FIELDS, ())?;
    emit_tail(out, date, len)?;
    Ok(())
}

pub fn head<Status: status::Source, H: field::Source<headers::Application>>(
    out: &mut Writer<'_>,
    date: Headers<'_>,
    status: Status::Value,
    fields: &H,
    len: usize,
) -> Result<(), Error> {
    let encodings = emit_head::<Status, _, usize>(out, date, status, &Gzip(fields), len)?;
    if encodings != 1 {
        return Err(Error::Encoding { actual: encodings });
    }
    Ok(())
}
