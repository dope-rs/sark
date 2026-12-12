pub mod body;
pub mod coding;
pub mod crc32;
pub mod gzip;
pub mod handoff;
pub mod headers;
pub mod phase;
pub mod status;
use std::collections::TryReserveError;

use o3::{
    alloc,
    alloc::BoxSliceExt as _,
    buffer::{
        storage,
        write::{self, consume},
    },
};
use sark_http::{
    field::{self, storage::Lower},
    literal,
    payload::{
        fixed,
        response::{
            Body, Encoded, dispatch, encoded, exact,
            headers::{Application, Fields, Group, Line},
            status::{Code, Source},
        },
    },
};

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    FieldWrite(consume::Error),
    FieldLength { expected: usize, actual: usize },
    Reserve(TryReserveError),
    Size(exact::Overflow),
    Exact(storage::BuildError<consume::Error>),
    Bounded(storage::BuildError<consume::Error>),
}

pub struct Success;

impl dispatch::Success for Success {
    const STATUS: Code = Code::CREATED;
}

impl Fields for Success {
    const FIELDS: Group<'static> = literal!(Group::try_new(
        headers::STATIC,
        b"content-type: text/plain\r\nx-static:  yes\r\n",
    ));
    type Lines = Line<Self, 1, Line<Self, 0>>;
}

#[derive(Debug)]
pub struct Capture<S = dispatch::Never> {
    status: Option<Code>,
    fields: Vec<(Vec<u8>, Vec<u8>)>,
    body: Vec<u8>,
    calls: usize,
    pointer: Option<usize>,
    pub stream: Option<S>,
}

impl<S> Default for Capture<S> {
    fn default() -> Self {
        Self {
            status: None,
            fields: Vec::new(),
            body: Vec::new(),
            calls: 0,
            pointer: None,
            stream: None,
        }
    }
}

impl<S> Capture<S> {
    pub const fn status(&self) -> Option<Code> {
        self.status
    }

    pub fn fields(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.fields
    }

    pub fn body(&self) -> &[u8] {
        &self.body
    }

    pub const fn calls(&self) -> usize {
        self.calls
    }

    pub const fn pointer(&self) -> Option<usize> {
        self.pointer
    }

    fn head<H: field::Source<Application>>(
        mut self,
        status: Code,
        headers: &H,
    ) -> Result<Self, (Error, Self)> {
        self.status = Some(status);
        let mut fields = Sink(&mut self.fields);
        if let Err(error) = headers.emit(&mut fields) {
            return Err((error, self));
        }
        self.calls += 1;
        Ok(self)
    }

    fn capture_body<'d, B: Body<'d>>(&mut self, body: B) -> Result<(), Error> {
        self.pointer = body.as_slice().map(|bytes| bytes.as_ptr() as usize);
        self.body
            .try_reserve_exact(body.len())
            .map_err(Error::Reserve)?;
        for segment in body.segments() {
            self.body.extend_from_slice(segment.as_ref());
        }
        Ok(())
    }
}

struct Sink<'a>(&'a mut Vec<(Vec<u8>, Vec<u8>)>);

impl Sink<'_> {
    fn try_field<E: field::Encode>(&mut self, name: &[u8], encoded: E) -> Result<(), Error> {
        let expected = encoded.encoded_len();
        let mut value = Vec::new();
        let mut stage = write::Staged::try_grow(&mut value, expected).map_err(Error::Allocation)?;
        encoded.try_write(&mut stage).map_err(Error::FieldWrite)?;
        stage
            .try_complete()
            .map_err(|error| {
                let (_, actual) = error.into_parts();
                Error::FieldLength { expected, actual }
            })?
            .commit();
        let name = Box::<[u8]>::try_copy(name)
            .map_err(|error| Error::Allocation(error.into()))?
            .into_vec();
        alloc::VecExt::try_reserve(self.0, 1).map_err(Error::Allocation)?;
        self.0.push((name, value));
        Ok(())
    }
}

impl<'field> field::Sink<'field, Application> for &mut Sink<'_> {
    type Error = Error;

    fn entry(self, field: field::Entry<'field, Application>) -> Result<Self, Self::Error> {
        self.try_field(field.name(), field.value())?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: Lower<&'field [u8], Application>,
        encoded: E,
        _: field::Indexing,
    ) -> Result<Self, Self::Error> {
        self.try_field(name.as_bytes(), encoded)?;
        Ok(self)
    }
}

impl<'req, 'd, S, Kind> dispatch::Transaction<'req, 'd, S, (), Kind> for Capture<S> {
    type Done = Result<Self, (Error, Self)>;

    fn fixed<Status: Source, H, B>(
        mut self,
        status: Status::Value,
        headers: H,
        body: B,
    ) -> Self::Done
    where
        H: field::Source<Application>,
        B: Body<'d>,
    {
        self = self.head(Status::code(status), &headers)?;
        match self.capture_body(body) {
            Ok(()) => Ok(self),
            Err(error) => Err((error, self)),
        }
    }

    fn statics<'body, Status: Source, H>(
        mut self,
        status: Status::Value,
        headers: H,
        body: fixed::Body<'body>,
    ) -> Self::Done
    where
        H: field::Source<Application>,
        'body: 'd,
    {
        self = self.head(Status::code(status), &headers)?;
        let bytes = body.as_slice();
        if let Err(error) = self
            .body
            .try_reserve_exact(bytes.len())
            .map_err(Error::Reserve)
        {
            return Err((error, self));
        }
        self.body.extend_from_slice(bytes);
        Ok(self)
    }

    fn encoded<const EXACT: bool, Status: Source>(
        mut self,
        status: Status::Value,
        headers: impl field::Source<Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        self = self.head(Status::code(status), &headers)?;
        use encoded::raw::Prepared as _;

        let (limit, body) = match body.try_prepare() {
            Ok(prepared) => prepared.into_parts(),
            Err(error) => return Err((Error::Size(error.discard().into()), self)),
        };
        if let Err(error) = self
            .body
            .try_reserve_exact(limit.saturating_sub(self.body.len()))
            .map_err(Error::Reserve)
        {
            return Err((error, self));
        }
        self.body.resize(limit, 0);
        let written = match Encoded::<EXACT>.write(body, write::raw::Slice::new(&mut self.body)) {
            Ok(written) => written,
            Err(error) => {
                return Err((
                    if EXACT {
                        Error::Exact(error)
                    } else {
                        Error::Bounded(error)
                    },
                    self,
                ));
            }
        };
        if !EXACT {
            self.body.truncate(written);
        }
        Ok(self)
    }

    fn stream<Status: Source>(
        mut self,
        status: Status::Value,
        headers: impl field::Source<Application>,
        stream: Option<S>,
    ) -> Self::Done {
        self = self.head(Status::code(status), &headers)?;
        self.stream = stream;
        Ok(self)
    }
}
