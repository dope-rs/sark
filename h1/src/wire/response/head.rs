use std::{borrow::Borrow, mem};

use o3::buffer::write::{self, Sink as _};
use sark_http::{
    field,
    h1::{
        codec::numbers::Wire as _,
        head::{line::Version, response::Server},
    },
    payload::response::{
        headers,
        status::{self, Code},
    },
};

use crate::wire::response::{Context, Error, consts, framing};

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

fn count<C: Count>(total: &mut C, name: &[u8]) -> Result<(), Error> {
    let Ok(name) = <&[u8; 16]>::try_from(name) else {
        return Ok(());
    };
    if name == b"content-encoding" {
        total.add()?;
    }
    Ok(())
}

impl framing::Padded {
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

impl Writer<'_> {
    pub(in crate::wire) fn fields<C: Count>(
        &mut self,
        source: &impl field::Source<headers::Application>,
    ) -> Result<C, Error> {
        let mut fields = Fields {
            out: self,
            count: C::default(),
        };
        source.emit(&mut fields)?;
        Ok(fields.count)
    }

    pub(in crate::wire) fn group<'group, C: Count, G: Borrow<headers::Group<'group>> + ?Sized>(
        &mut self,
        group: &G,
        count: C,
    ) -> Result<C, Error> {
        let group: &headers::Group<'group> = group.borrow();
        'bulk: {
            let mut total = count;
            for entry in group.entries() {
                if entry.name() == b"content-encoding" && total.add().is_err() {
                    break 'bulk;
                }
            }
            if self.put(group.wire()).is_ok() {
                return Ok(total);
            }
        }
        let mut fields = Fields { out: self, count };
        for entry in group.entries() {
            field::Sink::entry(&mut fields, *entry)?;
        }
        Ok(fields.count)
    }
}

struct Fields<'a, 'out, C> {
    out: &'a mut Writer<'out>,
    count: C,
}

#[derive(Default)]
struct Measure {
    len: usize,
    encodings: usize,
}

impl<'field, C: Count> field::Sink<'field, headers::Application> for &mut Fields<'_, '_, C> {
    type Error = Error;

    /// Bulk admission commits bytes and count together; failures replay scalar writes.
    fn group<'group: 'field, G: Borrow<headers::Group<'group>> + ?Sized>(
        self,
        group: &G,
    ) -> Result<Self, Self::Error> {
        self.count = self.out.group(group, self.count)?;
        Ok(self)
    }

    fn entry(self, entry: headers::Entry<'field>) -> Result<Self, Self::Error> {
        let entry = entry.as_record();
        let (name, value) = (entry.name, entry.value);
        self.out.put(name)?;
        self.out.put(b": ")?;
        self.out.put(value)?;
        self.out.put(consts::CRLF)?;
        count(&mut self.count, name)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: headers::Name<&'field [u8]>,
        encoded: E,
        _: field::Indexing,
    ) -> Result<Self, Self::Error> {
        let name = name.as_bytes();
        let len = encoded.encoded_len();
        self.out.put(name)?;
        self.out.put(b": ")?;
        let current = self.out.out.len();
        let start = self.out.start;
        let mut split = self
            .out
            .out
            .try_split(0, len)
            .map_err(|error| Writer::failure(current - start, error))?;
        let mut value = split.body();
        encoded
            .try_write(&mut value)
            .map_err(Error::ValueCapacity)?;
        split.try_commit().map_err(Error::ValueCapacity)?;
        self.out.put(consts::CRLF)?;
        count(&mut self.count, name)?;
        Ok(self)
    }
}

impl Measure {
    fn add(&mut self, added: usize) -> Result<(), Error> {
        let current = self.len;
        self.len = current
            .checked_add(added)
            .ok_or(Error::PlanOverflow { current, added })?;
        Ok(())
    }

    fn finish_field(&mut self, name: &[u8]) -> Result<(), Error> {
        self.add(2 * consts::CRLF.len())?;
        count(&mut self.encodings, name)
    }
}

impl<'field> field::Sink<'field, headers::Application> for &mut Measure {
    type Error = Error;

    fn entry(self, entry: headers::Entry<'field>) -> Result<Self, Self::Error> {
        let entry = entry.as_record();
        let (name, value) = (entry.name, entry.value);
        self.add(name.len())?;
        self.add(value.len())?;
        self.finish_field(name)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: headers::Name<&'field [u8]>,
        value: E,
        _: field::Indexing,
    ) -> Result<Self, Self::Error> {
        let name = name.as_bytes();
        self.add(name.len())?;
        self.add(value.encoded_len())?;
        self.finish_field(name)?;
        Ok(self)
    }
}

const OK: &[u8] = b"HTTP/1.1 200 OK\r\n";

pub struct Writer<'a> {
    out: write::raw::Slice<'a, &'a mut usize>,
    start: usize,
}

impl<'a> Writer<'a> {
    pub fn exact(out: write::raw::Slice<'a, &'a mut usize>) -> Self {
        let start = out.len();
        Self { out, start }
    }

    pub fn reborrow(&mut self) -> write::raw::Slice<'_, &mut usize> {
        self.out.reborrow()
    }

    pub(in crate::wire) fn stage(&mut self) -> write::raw::Stage<'_, 'a, &'a mut usize> {
        self.out.stage()
    }

    pub(in crate::wire) fn try_split(
        &mut self,
        head: usize,
        body: usize,
    ) -> Result<write::raw::Split<'_, 'a, &'a mut usize>, write::consume::Error> {
        self.out.try_split(head, body)
    }

    pub(in crate::wire) fn status_len<Status: status::Source>(status: Status::Value) -> usize {
        let status = Status::code(status);
        if status == Code::OK {
            OK.len()
        } else {
            consts::STATUS.len() + 3 + 1 + status.reason().map_or(0, str::len) + consts::CRLF.len()
        }
    }

    pub fn len(&self) -> usize {
        self.out.len() - self.start
    }

    pub(in crate::wire) fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.out
            .write_slice(bytes)
            .map_err(|error| Self::failure(self.len(), error))
    }

    pub(in crate::wire) fn put_decimal(&mut self, value: usize) -> Result<(), Error> {
        self.put(value.decimal_uninit(&mut [mem::MaybeUninit::uninit(); 20]))
    }

    fn failure(current: usize, error: write::consume::Error) -> Error {
        let (added, room) = error.into_parts();
        match current.checked_add(added.get()) {
            Some(required) => Error::WriteCapacity {
                required,
                actual: current + room,
            },
            None => Error::WriteOverflow {
                current,
                added: added.get(),
            },
        }
    }

    pub(in crate::wire) fn put_status<Status: status::Source>(
        &mut self,
        version: Version,
        status: Status::Value,
    ) -> Result<(), Error> {
        let status = Status::code(status);
        if status == Code::OK {
            return self.put(match version {
                Version::Ten => b"HTTP/1.0 200 OK\r\n",
                Version::Eleven => OK,
            });
        }
        self.put(version.as_bytes())?;
        self.put(b" ")?;
        self.put(&status.as_bytes())?;
        self.put(b" ")?;
        if let Some(reason) = status.reason() {
            self.put(reason.as_bytes())?;
        }
        self.put(consts::CRLF)
    }

    pub(in crate::wire) fn end_head(
        &mut self,
        response: Context,
        date: Option<&[u8; 29]>,
        server: Server,
    ) -> Result<(), Error> {
        let connection = response.connection_field();
        if !connection.is_empty() {
            self.put(connection)?;
        }
        match server {
            Server::Omit => {}
            Server::Include => self.put(consts::SERVER)?,
        }
        if let Some(date) = date {
            self.put(consts::DATE)?;
            self.put(date)?;
            self.put(consts::CRLF)?;
        }
        self.put(consts::CRLF)
    }
}
