use o3::buffer::resident::bound::Unbounded;
use sark_core::{
    http::{
        field::{self, Value},
        payload::{
            self,
            compress::dynamic::ENTRY_OVERHEAD,
            response::{
                dispatch::{Emit, Polled, Transaction},
                headers::Application,
                status::Code,
            },
        },
    },
    literal,
};

use crate::files::{Coding, Error, Finish, Method, Mode, cache};

impl<'p, 'd, const HEAD: bool> Finish<Response<'p, 'd, HEAD>> for Method<HEAD>
where
    Self: Mode<'p, 'd>,
{
    type Output = Response<'p, 'd, HEAD>;

    fn finish(self, result: Result<Self::Output, Error>) -> Self::Output {
        result.unwrap_or_else(Error::response)
    }
}

pub struct Response<'p, 'd, const HEAD: bool>
where
    Method<HEAD>: Mode<'p, 'd>,
{
    pub(super) status: Code,
    pub(super) body: Option<<Method<HEAD> as Mode<'p, 'd>>::Body>,
    pub(super) mime: Value<&'d [u8]>,
    pub(super) coding: Coding,
}

impl<'p, 'd, const HEAD: bool> Response<'p, 'd, HEAD>
where
    Method<HEAD>: Mode<'p, 'd>,
{
    pub(super) fn memory(asset: cache::Asset<'d>) -> Self {
        Self {
            status: Code::OK,
            body: Method::<HEAD>::memory(asset.data, asset.length),
            mime: asset.mime,
            coding: asset.coding,
        }
    }

    pub(super) fn empty(status: Code) -> Self {
        Self {
            status,
            body: None,
            mime: literal!(mime(b"text/plain")),
            coding: Coding::Identity,
        }
    }

    pub const fn status(&self) -> Code {
        self.status
    }
}

impl<'p, 'req, 'd, D, R: Copy + 'd, const HEAD: bool> Emit<'req, 'd, D, R>
    for Response<'p, 'd, HEAD>
where
    Method<HEAD>: Mode<'p, 'd>,
{
    type Kind = Polled<true>;
    type Stream = <Method<HEAD> as Mode<'p, 'd>>::Body;
    type Bound = Unbounded;

    const BODY: payload::Kind = payload::Kind::Stream;

    fn consume<W: Transaction<'req, 'd, Self::Stream, R, Self::Kind>>(self, writer: W) -> W::Done {
        Method::<HEAD>::emit(
            self.body,
            self.status,
            Fields {
                mime: self.mime,
                coding: self.coding,
            },
            writer,
        )
    }
}

struct Fields<'d> {
    mime: Value<&'d [u8]>,
    coding: Coding,
}

impl Fields<'_> {
    const MIME_MAX: usize = 37;
    const CONTENT_TYPE: field::Lower<&'static [u8], Application> =
        crate::header_name!("content-type");
    const CONTENT_ENCODING: field::Lower<&'static [u8], Application> =
        crate::header_name!("content-encoding");
    const VARY: field::Entry<'static, Application> = field::Entry::new(
        crate::header_name!("vary"),
        literal!(Value::try_bytes(b"accept-encoding")),
    );
}

impl field::Source<Application> for Fields<'_> {
    const SECTION_SIZE: Option<usize> = Some(
        3 * ENTRY_OVERHEAD
            + Self::CONTENT_TYPE.get().len()
            + Self::MIME_MAX
            + Self::VARY.name().len()
            + Self::VARY.value().get().len()
            + Self::CONTENT_ENCODING.get().len()
            + Coding::MAX_LEN,
    );

    fn emit<'a, Out: field::Sink<'a, Application>>(&'a self, sink: Out) -> Result<Out, Out::Error> {
        let sink = sink.entry(field::Entry::new(Self::CONTENT_TYPE, self.mime))?;
        let sink = sink.entry(Self::VARY)?;
        match self.coding.encoding() {
            Some(value) => sink.entry(field::Entry::new(Self::CONTENT_ENCODING, value)),
            None => Ok(sink),
        }
    }
}

const fn mime(bytes: &[u8]) -> Result<Value<&[u8]>, ()> {
    match Value::try_bytes(bytes) {
        Ok(value) if bytes.len() <= Fields::MIME_MAX => Ok(value),
        _ => Err(()),
    }
}

pub(super) enum Mime<'a, 'd> {
    Leaf(&'a [u8]),
    Value(Value<&'d [u8]>),
}

impl<'d> Mime<'_, 'd> {
    pub(super) fn resolve(&self) -> Value<&'d [u8]> {
        match self {
            Self::Leaf(leaf) => content_type(leaf),
            Self::Value(value) => *value,
        }
    }
}

pub(super) fn content_type<'d>(name: &[u8]) -> Value<&'d [u8]> {
    match name {
        [.., b'.', b'h', b't', b'm', b'l'] | [.., b'.', b'h', b't', b'm'] => {
            literal!(mime(b"text/html; charset=utf-8"))
        }
        [.., b'.', b'c', b's', b's'] => literal!(mime(b"text/css; charset=utf-8")),
        [.., b'.', b'j', b's'] | [.., b'.', b'm', b'j', b's'] => {
            literal!(mime(b"application/javascript; charset=utf-8"))
        }
        [.., b'.', b'j', b's', b'o', b'n'] => literal!(mime(b"application/json")),
        [.., b'.', b's', b'v', b'g'] => literal!(mime(b"image/svg+xml")),
        [.., b'.', b'w', b'e', b'b', b'p'] => literal!(mime(b"image/webp")),
        [.., b'.', b'w', b'o', b'f', b'f', b'2'] => literal!(mime(b"font/woff2")),
        [.., b'.', b'p', b'n', b'g'] => literal!(mime(b"image/png")),
        [.., b'.', b'j', b'p', b'g'] | [.., b'.', b'j', b'p', b'e', b'g'] => {
            literal!(mime(b"image/jpeg"))
        }
        [.., b'.', b'i', b'c', b'o'] => literal!(mime(b"image/x-icon")),
        [.., b'.', b't', b'x', b't'] => literal!(mime(b"text/plain; charset=utf-8")),
        _ => literal!(mime(b"application/octet-stream")),
    }
}
