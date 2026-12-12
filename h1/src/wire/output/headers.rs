use crate::wire::output::Error;
use crate::wire::response::{self, Context, Writer, framing};
use core::marker::PhantomData;
use o3::buffer::{storage, write};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field::{self, date::Value, storage::Lower},
    h1::head::{line::Version, request::Coding},
    literal,
    payload::{
        compress,
        response::{
            Content, Encode, Encoded,
            headers::{self, Application},
            status::Code,
        },
    },
};

struct GzipHeader;

pub(super) const GZIP: &[u8] = <GzipHeader as headers::Fields>::FIELDS.wire();

impl headers::Fields for GzipHeader {
    const FIELDS: headers::Group<'static> = {
        const ENTRIES: [field::Entry<'_, Application>; 1] = [field::Entry::new(
            literal!(Lower::try_header(b"content-encoding")),
            literal!(field::Value::try_bytes(b"gzip")),
        )];
        literal!(headers::Group::try_new(
            &ENTRIES,
            b"content-encoding: gzip\r\n"
        ))
    };

    type Lines = headers::Line<Self, 0>;
}

pub struct Headers<'a, P: PolicyOf> {
    pub(super) value: <P::Stamp as Value>::Bytes<'a>,
    pub(super) response: Context,
}

impl<'a, P: PolicyOf> Headers<'a, P> {
    pub const fn new(value: <P::Stamp as Value>::Bytes<'a>, response: Context) -> Self {
        Self { value, response }
    }

    pub(super) fn is_required(&self) -> bool {
        (const { P::POLICY.is_required() }) || self.response.coding() == Coding::GzipOnly
    }

    pub(super) fn body(
        out: &mut Writer<'_>,
        body: impl Encode,
        len: usize,
    ) -> Result<Option<storage::Exact>, Error> {
        let mut stage = out.stage();
        if let Ok(target) = stage.body().try_limit(len, 0) {
            Encoded::<true>.write(body, target)?;
            stage.commit();
            return Ok(None);
        }
        super::external(out.written(), len, body).map(Some)
    }

    pub fn fields<C, H>(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &H,
    ) -> Result<C, response::Error>
    where
        C: response::Count,
        H: field::Source<Application>,
    {
        out.put_status(self.response.version(), status)?;
        out.fields(fields, C::default())
    }

    fn tail(
        &self,
        out: &mut Writer<'_>,
        length: &impl framing::Framing,
    ) -> Result<(), response::Error> {
        length.write(out)?;
        out.end_head::<P>(self.response, self.value)
    }

    pub fn head<H: field::Source<Application>, C: response::Count>(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &H,
        len: usize,
    ) -> Result<C, response::Error> {
        self.framed(out, status, fields, framing::Length::new(len as u64))
    }

    pub(super) fn framed<H: field::Source<Application>, F: framing::Framing, C: response::Count>(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &H,
        frame: F,
    ) -> Result<C, response::Error> {
        let count = self.fields(out, status, fields)?;
        frame.write(out)?;
        out.end_head::<P>(self.response, self.value)?;
        Ok(count)
    }

    pub(super) fn negotiated<'writer, 'out>(
        &self,
        out: &'writer mut Writer<'out>,
        length: &impl framing::Framing,
        count: usize,
    ) -> Result<write::raw::Stage<'writer, 'out, &'out mut usize>, Error> {
        let base = out.written();
        let mut tail = out.stage();
        if let Err(error) = self.tail(&mut Writer::exact(tail.body()), length) {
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
        if const { P::POLICY.is_required() } && count != 0 {
            return Err(Error::Encoding { actual: count });
        }
        Ok(tail)
    }

    pub(super) fn fixed(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &impl field::Source<Application>,
        len: usize,
    ) -> Result<(), Error> {
        let encoded = self.head::<_, bool>(out, status, fields, len)?;
        self.identity(encoded)
    }

    pub(super) fn stream(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &impl field::Source<Application>,
        length: Option<u64>,
        gzip: bool,
    ) -> Result<(), Error> {
        let encoded = match length {
            Some(len) => {
                self.framed::<_, _, bool>(out, status, fields, framing::Length::new(len))?
            }
            None if self.response.version() == Version::Ten => {
                return Err(Error::StreamingVersion(Version::Ten));
            }
            None => self.framed::<_, _, bool>(out, status, fields, framing::Chunked)?,
        };
        if gzip && self.is_required() {
            return Err(Error::Compression(compress::Error::Unavailable));
        }
        self.identity(encoded)
    }

    pub fn compressed(&self, out: &mut Writer<'_>, length: &framing::Length) -> Result<(), Error> {
        out.fields(&PhantomData::<GzipHeader>, ())?;
        self.tail(out, length).map_err(Error::Wire)
    }

    pub(super) fn gzip<H: field::Source<Application>>(
        &self,
        out: &mut Writer<'_>,
        status: Code,
        fields: &H,
        length: &framing::Length,
    ) -> Result<(), Error> {
        let count = self.fields::<usize, _>(out, status, fields)?;
        self.compressed(out, length)?;
        if count != 0 {
            return Err(Error::Encoding { actual: count + 1 });
        }
        Ok(())
    }

    pub fn identity(&self, encoded: bool) -> Result<(), Error> {
        if encoded || self.response.coding().allows_plain() {
            Ok(())
        } else {
            Err(Error::NotAcceptable(self.response.coding()))
        }
    }

    pub fn content(&self, status: Code) -> Result<Content, Error> {
        if status.is_info() {
            return Err(Error::Informational(status));
        }
        match Content::new(const { P::METHOD }, status.as_u16()) {
            Content::Tunnel => Err(Error::Tunnel(status)),
            content => Ok(content),
        }
    }
}
