use std::ops::ControlFlow;

use o3::buffer::{
    self,
    write::{self, Init as _, Sink as _, consume},
};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::{self, date::Value, storage::Lower},
    h1::head::line::Version,
    payload::response::{headers, status::Code},
};

use crate::wire::response::{Context, Count, Error, consts, count_field};

impl Writer<'_> {
    pub(in crate::wire) fn fields<C: Count, H: field::Source<headers::Application>>(
        &mut self,
        source: &H,
        count: C,
    ) -> Result<C, Error> {
        let mut fields = Fields { out: self, count };
        if let Some(group) = const { H::GROUP } {
            if fields
                .try_wire(group.wire(), group.encodings())
                .is_continue()
            {
                field::Source::emit(group.entries(), &mut fields)?;
            }
        } else {
            source.emit(&mut fields)?;
        }
        Ok(fields.count)
    }
}

struct Fields<'a, 'out, C> {
    out: &'a mut Writer<'out>,
    count: C,
}

impl<C: Count> Fields<'_, '_, C> {
    fn try_wire(&mut self, wire: &[u8], added: usize) -> ControlFlow<()> {
        let mut count = self.count;
        if count.add(added).is_err() || self.out.put(wire).is_err() {
            return ControlFlow::Continue(());
        }
        self.count = count;
        ControlFlow::Break(())
    }
}

impl<'field, C: Count> field::Sink<'field, headers::Application> for &mut Fields<'_, '_, C> {
    type Error = Error;

    fn try_group(&mut self, group: &headers::Group<'field>) -> ControlFlow<()> {
        self.try_wire(group.wire(), group.encodings())
    }

    fn entry(self, entry: field::Entry<'field, headers::Application>) -> Result<Self, Self::Error> {
        let entry = entry.as_record();
        let (name, value) = (entry.name, entry.value);
        self.out.put_parts([name, b": ", value, consts::CRLF])?;
        count_field(&mut self.count, name)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: Lower<&'field [u8], headers::Application>,
        encoded: E,
        _: field::Indexing,
    ) -> Result<Self, Self::Error> {
        let name = name.as_bytes();
        let len = encoded.encoded_len();
        self.out.put_parts([name, b": "])?;
        let current = self.out.out.len();
        let start = self.out.start;
        let mut split = self
            .out
            .out
            .try_stage(len)
            .map_err(|error| Writer::failure(current - start, error))?;
        let mut value = split.body();
        encoded
            .try_write(&mut value)
            .map_err(Error::ValueCapacity)?;
        split.commit();
        self.out.put(consts::CRLF)?;
        count_field(&mut self.count, name)?;
        Ok(self)
    }
}

const OK: &[u8] = b"HTTP/1.1 200 OK\r\n";

pub(in crate::wire) struct StatusLine<'a> {
    pub(in crate::wire) prefix: &'a [u8],
    pub(in crate::wire) reason: Option<(&'a [u8; 3], &'a [u8])>,
}

impl<'a> StatusLine<'a> {
    pub(in crate::wire) const MAX_LEN: usize = {
        let mut actual = 100;
        let mut suffix = 0;
        while actual <= 599 {
            if let Ok(code) = Code::from_u16(actual)
                && let Some(reason) = code.reason()
            {
                let len = Self::suffix_len(reason.len());
                if len > suffix {
                    suffix = len;
                }
            }
            actual += 1;
        }
        Version::Eleven.as_bytes().len() + suffix
    };

    pub(in crate::wire) fn new(version: &'a Version, code: &'a Code, digits: &'a [u8; 3]) -> Self {
        if *code == Code::OK {
            Self {
                prefix: ok_line(*version),
                reason: None,
            }
        } else {
            Self {
                prefix: version.as_bytes(),
                reason: Some((digits, code.reason().unwrap_or_default().as_bytes())),
            }
        }
    }

    pub(in crate::wire) fn len(&self) -> usize {
        self.prefix.len()
            + self
                .reason
                .map_or(0, |parts| Self::suffix_len(parts.1.len()))
    }

    const fn suffix_len(reason: usize) -> usize {
        1 + 3 + 1 + reason + consts::CRLF.len()
    }

    pub(in crate::wire) fn parts(&self, digits: &'a [u8; 3], reason: &'a [u8]) -> [&'a [u8]; 6] {
        [self.prefix, b" ", digits, b" ", reason, consts::CRLF]
    }
}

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

    pub(in crate::wire) fn status_len(status: Code) -> usize {
        if status == Code::OK {
            OK.len()
        } else {
            Version::Eleven.as_bytes().len()
                + StatusLine::suffix_len(status.reason().map_or(0, str::len))
        }
    }

    pub fn written(&self) -> usize {
        self.out.len() - self.start
    }

    pub(in crate::wire) fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.out
            .write_slice(bytes)
            .map_err(|error| Self::failure(self.written(), error))
    }

    pub(super) fn init(&mut self, source: impl buffer::raw::Initializer) -> Result<(), Error> {
        self.out
            .try_init(source)
            .map_err(|error| Self::failure(self.written(), error))
    }

    pub(super) fn put_parts<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Error> {
        let base = self.written();
        let mut stage = self.out.stage();
        let mut dst = stage.body();
        let result = 'line: {
            for part in parts {
                if let Err(error) = dst.write_slice(part) {
                    break 'line Err(Self::failure(base + dst.len(), error));
                }
            }
            Ok(())
        };
        stage.commit();
        result
    }

    fn failure(current: usize, error: consume::Error) -> Error {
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

    pub(in crate::wire) fn put_status(
        &mut self,
        version: Version,
        code: Code,
    ) -> Result<(), Error> {
        let digits = code.as_bytes();
        let line = StatusLine::new(&version, &code, &digits);
        match line.reason {
            Some((digits, reason)) => self.put_parts(line.parts(digits, reason)),
            None => self.put(line.prefix),
        }
    }

    pub(in crate::wire) fn end_head<P: PolicyOf>(
        &mut self,
        response: Context,
        date: <P::Stamp as Value>::Bytes<'_>,
    ) -> Result<(), Error> {
        let field = response.persistence();
        if !field.is_empty() {
            self.put(field)?;
        }
        self.put(const { consts::vary(&P::POLICY) })?;
        match P::Stamp::bytes(date) {
            Some(date) => self.put_parts([consts::DATE, date, consts::CRLF, consts::CRLF]),
            None => self.put(consts::CRLF),
        }
    }
}

fn ok_line<'a>(version: Version) -> &'a [u8] {
    match version {
        Version::Ten => b"HTTP/1.0 200 OK\r\n",
        Version::Eleven => OK,
    }
}

#[derive(Default)]
pub(super) struct Measure {
    pub(super) len: usize,
    pub(super) encodings: usize,
}

impl Measure {
    pub(super) fn add(&mut self, added: usize) -> Result<(), Error> {
        let current = self.len;
        self.len = current
            .checked_add(added)
            .ok_or(Error::PlanOverflow { current, added })?;
        Ok(())
    }

    fn finish_field(&mut self, name: &[u8]) -> Result<(), Error> {
        self.add(2 * consts::CRLF.len())?;
        count_field(&mut self.encodings, name)
    }
}

impl<'field> field::Sink<'field, headers::Application> for &mut Measure {
    type Error = Error;

    fn try_group(&mut self, group: &headers::Group<'field>) -> ControlFlow<()> {
        if self.add(group.wire().len()).is_err() {
            return ControlFlow::Continue(());
        }
        self.encodings += group.encodings();
        ControlFlow::Break(())
    }

    fn entry(self, entry: field::Entry<'field, headers::Application>) -> Result<Self, Self::Error> {
        let entry = entry.as_record();
        let (name, value) = (entry.name, entry.value);
        self.add(name.len())?;
        self.add(value.len())?;
        self.finish_field(name)?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: Lower<&'field [u8], headers::Application>,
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
