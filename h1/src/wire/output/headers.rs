use crate::wire::response::{
    self, Context, Writer, consts,
    framing::{self, Framing as _},
};
use o3::buffer::{
    storage,
    write::{self, Sink as _, consume},
};
use sark_core::life::response::Capture;
use sark_http::{
    field,
    h1::head::{line::Version, response::Server},
    owner::evidence,
    payload::{
        compress::{self, Compression},
        response::{
            Content, Encode, dispatch, encoded, exact,
            headers::{self, Application},
            status::{self, Source as _},
        },
    },
};

use crate::wire::output::{Error, Mode};

const ENTRIES: [headers::Entry<'_>; 1] = [headers::Entry::new(
    field::literal!(headers::Name::try_bytes(b"content-encoding")),
    field::literal!(field::Value::try_bytes(b"gzip")),
)];
const FIELDS: headers::Group<'_> = field::literal!(headers::Group::try_new(
    &ENTRIES,
    b"content-encoding: gzip\r\n",
));

#[derive(Clone, Copy)]
pub struct Headers<'a> {
    pub value: Option<&'a [u8; 29]>,
    pub policy: crate::route::Policy,
    pub response: Context,
}

impl<'a> Headers<'a> {
    pub(crate) fn exact<R: exact::Reply>(
        self,
        bytes: write::raw::Slice<'_, &mut usize>,
        reply: R,
        capture: &mut impl Capture<dispatch::Sync>,
    ) -> Result<Option<storage::Exact>, Error> {
        let (status, fields, body) = reply.into_parts();
        let mut out = Writer::exact(bytes);
        if let Some(frame) = framing::Empty::omission(self.content(R::Status::code(status))?) {
            self.framed::<R::Status, _, _, ()>(&mut out, status, &fields, frame)?;
            return Ok(None);
        }
        let len = encoded::Source::<true>::try_limit(&body).map_err(|e| Error::Size(e.into()))?;
        self.head::<R::Status, _, ()>(&mut out, status, &fields, len)?;
        let stored = Self::body(&mut out, body, len)?;
        if stored.is_none() {
            super::copied::<false>(capture, len, len, evidence::Cause::Inline);
        }
        Ok(stored)
    }

    pub(super) fn body(
        out: &mut Writer<'_>,
        body: impl Encode,
        len: usize,
    ) -> Result<Option<storage::Exact>, Error> {
        let base = out.written();
        if base.checked_add(len).is_none() {
            return Err(Error::Overflow { base, added: len });
        }
        let mut stage = out.stage();
        if let Ok(target) = stage.body().try_limit(len, 0) {
            encoded::write::<true, _, _>(body, target)?;
            stage.commit();
            return Ok(None);
        }
        Ok(Some(encoded::build(body, len)?))
    }

    pub fn fields<Status: status::Source>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &impl field::Source<headers::Application>,
    ) -> Result<usize, response::Error> {
        out.put_status::<Status>(self.response.version(), status)?;
        out.fields(fields)
    }

    fn tail(self, out: &mut Writer<'_>, len: usize) -> Result<(), response::Error> {
        framing::Length(len as u64).write(out)?;
        out.end_head(self.response, self.value, self.policy)
    }

    pub fn head<
        Status: status::Source,
        H: field::Source<headers::Application>,
        C: response::Count,
    >(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        len: usize,
    ) -> Result<C, response::Error> {
        self.framed::<Status, _, _, _>(out, status, fields, framing::Length(len as u64))
    }

    pub(super) fn framed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        F: framing::Framing,
        C: response::Count,
    >(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        frame: F,
    ) -> Result<C, response::Error> {
        out.put_status::<Status>(self.response.version(), status)?;
        let count = out.fields(fields)?;
        frame.write(out)?;
        out.end_head(self.response, self.value, self.policy)?;
        Ok(count)
    }

    pub fn stage<'writer, 'out>(
        self,
        out: &'writer mut Writer<'out>,
        len: usize,
    ) -> Result<write::raw::Stage<'writer, 'out, &'out mut usize>, Error> {
        let base = out.written();
        let mut tail = out.stage();
        if let Err(error) = self.tail(&mut Writer::exact(tail.body()), len) {
            return Err(match error {
                response::Error::WriteCapacity { required, actual } => {
                    response::Error::WriteCapacity {
                        required: base + required,
                        actual: base + actual,
                    }
                }
                response::Error::WriteOverflow { current, added } => {
                    response::Error::WriteOverflow {
                        current: base + current,
                        added,
                    }
                }
                error => error,
            }
            .into());
        }
        Ok(tail)
    }

    pub(super) fn negotiated<'writer, 'out>(
        self,
        out: &'writer mut Writer<'out>,
        len: usize,
        count: usize,
    ) -> Result<write::raw::Stage<'writer, 'out, &'out mut usize>, Error> {
        let tail = self.stage(out, len)?;
        if self.policy.is_required() && count != 0 {
            return Err(Error::Encoding { actual: count });
        }
        Ok(tail)
    }

    pub(super) fn fixed<Status: status::Source>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &impl field::Source<Application>,
        len: usize,
    ) -> Result<(), Error> {
        let encoded = self.head::<Status, _, bool>(out, status, fields, len)?;
        self.identity(encoded)
    }

    pub(super) fn padded<Status: status::Source>(
        self,
        mut split: write::raw::Split<'_, '_, &mut usize>,
        status: Status::Value,
        fields: &impl field::Source<Application>,
        len: usize,
    ) -> Result<(), Error> {
        let encoded = self.framed::<Status, _, _, bool>(
            &mut Writer::exact(split.head()),
            status,
            fields,
            framing::Padded(len),
        )?;
        if let Err(error) = split.try_commit() {
            let (expected, actual) = error.into_parts();
            return Err(response::Error::HeadLength {
                expected: expected.get(),
                actual,
            }
            .into());
        }
        self.identity(encoded)
    }

    pub(super) fn stream<Status: status::Source>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &impl field::Source<Application>,
        length: Option<u64>,
        mode: &Mode<impl Compression>,
    ) -> Result<(), Error> {
        let encoded = match length {
            Some(len) => {
                self.framed::<Status, _, _, bool>(out, status, fields, framing::Length(len))?
            }
            None if self.response.version() == Version::Ten => {
                return Err(Error::StreamingVersion(Version::Ten));
            }
            None => self.framed::<Status, _, _, bool>(out, status, fields, framing::Chunked)?,
        };
        if mode.is_required() {
            return Err(Error::Compression(compress::Error::Unavailable));
        }
        self.identity(encoded)
    }

    pub fn compressed(self, out: &mut Writer<'_>, len: usize) -> Result<(), Error> {
        out.group(&FIELDS, ())?;
        self.tail(out, len)?;
        Ok(())
    }

    pub(super) fn gzip<Status: status::Source, H: field::Source<headers::Application>>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        len: usize,
    ) -> Result<(), Error> {
        let count = self.fields::<Status>(out, status, fields)?;
        let count = out.group(&FIELDS, count)?;
        self.tail(out, len)?;
        if count != 1 {
            return Err(Error::Encoding { actual: count });
        }
        Ok(())
    }

    pub fn write(
        self,
        prefix: &[u8],
        body: &[u8],
        mut out: write::raw::Slice<'_, &mut usize>,
    ) -> Result<(), consume::Error> {
        let server = match self.policy.server {
            Server::Include => consts::SERVER,
            Server::Omit => &[],
        };
        let (name, value, end): (&[u8], &[u8], &[u8]) = match self.value {
            Some(date) => (consts::DATE, date, b"\r\n\r\n"),
            None => (&[], &[], consts::CRLF),
        };
        out.write_slices([
            self.response.version().as_bytes(),
            prefix,
            self.response.connection_field(),
            self.policy.vary(),
            server,
            name,
            value,
            end,
            body,
        ])
    }

    pub fn identity(self, encoded: bool) -> Result<(), Error> {
        if encoded || self.response.coding().allows_plain() {
            Ok(())
        } else {
            Err(Error::NotAcceptable(self.response.coding()))
        }
    }

    pub fn content(self, status: status::Code) -> Result<Content, Error> {
        if status.is_info() {
            return Err(Error::Informational(status));
        }
        match Content::new(self.response.method(), status.as_u16()) {
            Content::Tunnel => Err(Error::Tunnel(status)),
            content => Ok(content),
        }
    }
}
