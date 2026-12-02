use std::cell::Cell;

use o3::buffer::{
    storage::{self, Shared},
    write::{self, Sink as _, consume},
};
use sark::http::{
    field::{self, Value},
    payload::{
        fixed, response,
        response::{
            dispatch::{Never, Transaction},
            encoded, exact, headers,
            status::{self, Code},
        },
    },
};
use sark_json::writing::{Size, TryEncode, TryMaxSize};

#[derive(Debug)]
pub enum Error {
    Fixed,
    Capacity(consume::Error),
    Field(consume::Error),
    Size(exact::Overflow),
    Build(storage::BuildError<consume::Error>),
}

pub struct Fields<'out> {
    pub out: write::Staged<&'out mut Vec<u8>, usize>,
}

impl<'field> field::Sink<'field, headers::Application> for &mut Fields<'_> {
    type Error = consume::Error;

    fn entry(self, field: headers::Entry<'field>) -> Result<Self, Self::Error> {
        self.out
            .write_slices([field.name(), b": ", field.value().as_bytes(), b"\r\n"])?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: headers::Name<&'field [u8]>,
        value: E,
        _: field::Indexing,
    ) -> Result<Self, Self::Error> {
        self.out.write_slices([name.get(), b": "])?;
        value.try_write(&mut self.out)?;
        self.out.write_slice(b"\r\n")?;
        Ok(self)
    }
}

pub struct SliceSink<'a, 'out>(pub &'a mut [u8], pub Option<&'a mut Fields<'out>>);

impl SliceSink<'_, '_> {
    fn fields(&mut self, headers: &impl field::Source<headers::Application>) -> Result<(), Error> {
        if let Some(fields) = self.1.as_deref_mut() {
            headers.emit(fields).map_err(Error::Field)?;
        }
        Ok(())
    }
}

impl<'req, 'd, Ranges: Copy + 'd> Transaction<'req, 'd, Never, Ranges> for SliceSink<'_, '_> {
    type Done = Result<(Code, usize), Error>;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        B: response::Body<'d, Ranges>,
    >(
        self,
        _: Status::Value,
        _: H,
        _: B,
    ) -> Self::Done {
        Err(Error::Fixed)
    }

    fn statics<'body: 'd, Status: status::Source, H>(
        mut self,
        status: Status::Value,
        headers: H,
        body: fixed::Body<'body>,
    ) -> Self::Done
    where
        H: field::Source<headers::Application>,
    {
        self.fields(&headers)?;
        write::raw::Slice::new(self.0)
            .write_slice(body.as_slice())
            .map_err(Error::Capacity)?;
        Ok((Status::code(status), body.len()))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        headers: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        self.fields(&headers)?;
        let limit = body
            .try_limit()
            .map_err(|error| Error::Size(error.into()))?;
        let target = write::raw::Slice::new(self.0)
            .try_limit(limit, 0)
            .map_err(storage::BuildError::Capacity)
            .map_err(Error::Build)?;
        let len = encoded::write::<EXACT, _, _>(body, target).map_err(Error::Build)?;
        Ok((Status::code(status), len))
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        headers: impl field::Source<headers::Application>,
        stream: Option<Never>,
    ) -> Self::Done {
        match stream {
            Some(never) => match never {},
            None => <Self as Transaction<'req, 'd, Never, Ranges>>::statics::<Status, _>(
                self,
                status,
                headers,
                fixed::Body::new(&[]),
            ),
        }
    }
}

pub struct RawBody<'req> {
    pub key: &'req [u8],
    pub nonce: &'req [u8],
}

impl exact::Body for RawBody<'_> {
    fn encoded_len(&self) -> usize {
        self.key.len() + 1 + self.nonce.len()
    }
}

impl response::Encode for RawBody<'_> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Sink<Error = consume::Error>,
    {
        let key = self.key;
        let nonce = self.nonce;
        write::Sink::write_slices(out, [key, b":", nonce])
    }
}

#[sark::response(exact)]
#[header("content-type", "text/plain")]
#[header_static("Cache-Control", "no-store")]
pub struct RawReply<'req> {
    pub status: Code,
    pub body: RawBody<'req>,
    #[header("x-key")]
    pub key: Value<&'req [u8]>,
    #[header("x-owned")]
    pub owned: Value<storage::Shared>,
}

#[sark_json::json(try_encode)]
pub struct Body {
    pub ok: bool,
    pub value: u64,
    pub shared: Shared,
    pub local: storage::Shared,
}

#[sark::response(json)]
#[header("content-type", "application/json")]
pub struct Reply {
    pub status: Code,
    pub body: Body,
}

#[sark::response(json)]
pub struct Unsigned {
    pub status: Code,
    pub body: usize,
}

#[derive(Default)]
pub struct Counted {
    pub bytes: &'static [u8],
    pub sizes: Cell<usize>,
    pub bounds: Cell<usize>,
    pub writes: Cell<usize>,
}

impl Size for &Counted {
    fn json_size(&self) -> usize {
        self.sizes.set(self.sizes.get() + 1);
        self.bytes.len()
    }
}

impl TryMaxSize for &Counted {
    type Error = exact::Overflow;

    fn try_max_size(&self) -> Result<usize, Self::Error> {
        self.bounds.set(self.bounds.get() + 1);
        Ok(self.bytes.len())
    }
}

impl TryEncode for &Counted {
    fn try_write<W: write::Sink>(&self, writer: &mut W) -> Result<(), W::Error> {
        self.writes.set(self.writes.get() + 1);
        writer.write_slice(self.bytes)
    }
}

#[sark::response(json)]
#[header("content-type", "application/json")]
pub struct CountedReply<'a> {
    pub status: Code,
    pub body: &'a Counted,
}

#[sark::handler]
pub fn borrowed<'a>(state: &Cell<&'a Counted>) -> CountedReply<'a> {
    CountedReply {
        status: Code::OK,
        body: state.get(),
    }
}

#[sark::response(raw)]
pub struct Plain {
    pub status: Code,
    pub body: &'static [u8],
}

#[sark::response(raw)]
pub struct StaticReply<'field> {
    pub status: Code,
    pub body: fixed::Body<'field>,
}

#[sark::response(raw)]
pub struct View<'req, 'd> {
    pub status: Code,
    pub body: fixed::Body<'d>,
    #[header("x-value")]
    pub value: Value<&'req [u8]>,
}
