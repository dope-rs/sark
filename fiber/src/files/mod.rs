mod body;

use std::{borrow::Cow, num::NonZero, path::PathBuf};

use dope::{
    core::{
        BranchError, Errno,
        dope_sys::io::file::Kind,
        driver::{
            self,
            route::KeyTag,
            settings::{Domain, Resource, Routes, claim, errors},
            storage::{Exhausted, Resident},
        },
        executor::task::Fiber,
        io::fs,
    },
    manifold::file::read::{self, Operation},
};
use fs::{
    open,
    path::{self, Component, Relative, RelativeOpenError},
};
use o3::buffer::resident::bound::Unbounded;
use o3::{
    alloc::VecExt as _,
    buffer::{
        resident,
        storage::{self, alloc},
    },
    mem::{Rejected, credit},
};
use sark_http::payload;
use sark_http::{
    field::{self, Value, head::Qualities, text::Ascii},
    literal,
    payload::response::{
        dispatch::{Emit, Polled, Transaction},
        status::Code,
    },
};

pub use body::Body;

pub const CHUNK_BYTES: usize = 16 * 1024;

pub struct Layout<const ROUTE: u8> {
    reader: read::Layout<KeyTag<ROUTE>>,
    bytes: Resident,
}

impl<const ROUTE: u8> Layout<ROUTE> {
    pub fn try_new(count: NonZero<u32>, bytes: usize) -> Result<Self, read::CreateError> {
        Ok(Self {
            reader: read::Layout::try_new(count)?,
            bytes: Resident::bytes(bytes),
        })
    }

    pub fn install<'d>(
        &self,
        driver: &mut driver::Local<'d>,
    ) -> Result<(read::Port<'d>, resident::Budget<'d>), BranchError<read::CreateError, Exhausted>>
    {
        let port = self.reader.try_port().map_err(BranchError::First)?;
        let budget = driver
            .storage()
            .budget(self.bytes)
            .map_err(BranchError::Second)?;
        Ok((port, budget))
    }
}

impl<const ROUTE: u8> Resource for Layout<ROUTE> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.reader
            .include_in(needs)?
            .include(claim::Claim::new(Routes::EMPTY).domains(Domain::ONE))
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Server<'p, 'd, A, const ROUTE: u8> {
    #[pin]
    #[app]
    pub network: A,
    #[pin]
    #[app]
    pub reader: read::Reader<'p, 'd, KeyTag<ROUTE>>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Coding {
    Identity,
    Gzip,
    Br,
}

impl Coding {
    fn suffix<'a>(self) -> Option<Component<'a>> {
        match self {
            Self::Identity => None,
            Self::Gzip => Some(literal!(Component::parse_bytes(b".gz"))),
            Self::Br => Some(literal!(Component::parse_bytes(b".br"))),
        }
    }

    fn encoding<'a>(self) -> Option<Value<&'a [u8]>> {
        match self {
            Self::Identity => None,
            Self::Gzip => Some(literal!(Value::try_bytes(b"gzip"))),
            Self::Br => Some(literal!(Value::try_bytes(b"br"))),
        }
    }
}

pub struct Directory<const PRECOMPRESSED: bool = false>(PathBuf);

impl Directory {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }

    pub fn sidecars(self) -> Directory<true> {
        Directory(self.0)
    }
}

impl<const PRECOMPRESSED: bool> Directory<PRECOMPRESSED> {
    pub fn install<'p, 'd>(
        self,
        port: &'p read::Port<'d>,
        budget: resident::Budget<'d>,
    ) -> Result<Mount<'p, 'd, PRECOMPRESSED>, open::Error> {
        Ok(Mount {
            directory: fs::Dir::open(&self.0)?,
            port,
            budget,
        })
    }
}

pub struct Mount<'p, 'd, const PRECOMPRESSED: bool = false> {
    directory: fs::Dir,
    port: &'p read::Port<'d>,
    budget: resident::Budget<'d>,
}

#[crate::request]
pub struct Request {
    #[path]
    file: storage::Shared,
    #[header("accept-encoding")]
    encoding: Option<Qualities>,
}

impl<'p, 'd, const PRECOMPRESSED: bool> Mount<'p, 'd, PRECOMPRESSED> {
    pub fn serve<const HEAD: bool>(
        &self,
        request: Request<'d>,
    ) -> impl Fiber<'d, Output = Response<'p, 'd>> {
        crate::fiber! { 'd => async move {
            match self.try_serve::<HEAD>(request).await {
                Ok(response) => response,
                Err(error) => error.response(),
            }
        } }
    }

    pub fn try_serve<const HEAD: bool>(
        &self,
        request: Request<'d>,
    ) -> impl Fiber<'d, Output = Result<Response<'p, 'd>, Error>> {
        crate::fiber! { 'd => async move {
            let (file, mime, coding) = {
                let Request { file, encoding, .. } = request;
                let name = decode(file.as_ref())?;
                let path = Relative::parse(&name).map_err(Error::Path)?;
                let qualities = encoding.unwrap_or_default();
                let identity = (qualities.identity(), Coding::Identity);
                let mut choices = if PRECOMPRESSED {
                    [
                        identity,
                        (qualities.gzip(), Coding::Gzip),
                        (qualities.br(), Coding::Br),
                    ].into()
                } else {
                    o3::depot::array::copy::Vec::from_one(identity)
                };
                if PRECOMPRESSED {
                    choices.sort_unstable();
                }
                loop {
                    let Some((1.., coding)) = choices.pop() else {
                        return Err(Error::NotAcceptable);
                    };
                    let suffix = coding.suffix();
                    let open = match self.opening(path, suffix) {
                        Err(Error::Confine(RelativeOpenError::Length { .. })) if suffix.is_some() => continue,
                        request => request?,
                    };
                    match open.await? {
                        Err(read::Error::System(Errno::NOT_FOUND)) if suffix.is_some() => continue,
                        result => break (result.map_err(Error::Open)?, content_type(&name), coding),
                    }
                }
            };
            let metadata = Operation::new(self.port, read::Metadata::new(file)).await;
            let body = Body::new::<HEAD>(metadata, self.port, self.budget)?;
            Ok(Response { status: Code::OK, body, mime, coding })
        } }
    }

    pub fn open(
        &self,
        name: &[u8],
    ) -> Result<
        impl Fiber<'d, Output = Result<Option<Body<'p, 'd>>, Error>> + use<'p, 'd, PRECOMPRESSED>,
        Error,
    > {
        let open = self.opening(Relative::parse(name).map_err(Error::Path)?, None)?;
        let port = self.port;
        let budget = self.budget;
        Ok(crate::fiber! { 'd => async move {
            let file = open.await?.map_err(Error::Open)?;
            let metadata = Operation::new(port, read::Metadata::new(file)).await;
            Body::new::<false>(metadata, port, budget)
        } })
    }

    fn opening(
        &self,
        path: Relative<'_>,
        suffix: Option<Component<'_>>,
    ) -> Result<Operation<'p, 'd, fs::raw::OpenRequest<()>>, Error> {
        let request = path
            .open(
                &self.directory,
                suffix,
                open::Options::new(open::Access::Read).nonblock(),
            )
            .map_err(Error::Confine)?;
        Ok(Operation::new(self.port, request))
    }
}

fn decode(name: &[u8]) -> Result<Cow<'_, [u8]>, Error> {
    let Some(first) = name.iter().position(|&byte| byte == b'%') else {
        return Ok(Cow::Borrowed(name));
    };
    let mut decoded = Vec::try_new(name.len())
        .map_err(|cause| Error::Confine(RelativeOpenError::Allocation(cause)))?;
    decoded.extend_from_slice(&name[..first]);
    let mut bytes = name[first..].iter().copied();
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let pair = [
                bytes.next().ok_or(Error::Escape)?,
                bytes.next().ok_or(Error::Escape)?,
            ];
            let octet = Ascii::new(&pair).hex_octet().ok_or(Error::Escape)?;
            if octet == b'/' {
                return Err(Error::EscapedSeparator);
            }
            octet
        } else {
            byte
        });
    }
    Ok(Cow::Owned(decoded))
}

pub struct Response<'p, 'd> {
    status: Code,
    body: Option<Body<'p, 'd>>,
    mime: Value<&'d [u8]>,
    coding: Coding,
}

impl Response<'_, '_> {
    pub const fn status(&self) -> Code {
        self.status
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Path(path::Error),
    EscapedSeparator,
    Escape,
    NotAcceptable,
    Confine(RelativeOpenError),
    Admission(read::Admission),
    Open(read::Error),
    Metadata(read::MetadataError),
    Kind(Kind),
    Buffer(storage::AllocError<credit::Error>),
    Read(read::Error),
    Offset(fs::Extent),
    Changed {
        expected: fs::Offset,
        observed: fs::Offset,
    },
    Truncated {
        expected: fs::Offset,
        observed: fs::Offset,
    },
    Copy(alloc::Error<credit::Error>),
}

impl<T> From<Rejected<T, read::Admission>> for Error {
    fn from(rejected: Rejected<T, read::Admission>) -> Self {
        Self::Admission(rejected.discard())
    }
}

impl Error {
    pub fn response<'p, 'd>(self) -> Response<'p, 'd> {
        let status = match self {
            Self::Path(_) | Self::Kind(_) | Self::Escape | Self::EscapedSeparator => {
                Code::NOT_FOUND
            }
            Self::NotAcceptable => Code::NOT_ACCEPTABLE,
            Self::Open(read::Error::System(
                Errno::NOT_FOUND | Errno::NOT_DIRECTORY | Errno::SYMLINK_LOOP,
            )) => Code::NOT_FOUND,
            Self::Admission(read::Admission::Full) | Self::Buffer(_) | Self::Copy(_) => {
                Code::SERVICE_UNAVAILABLE
            }
            _ => Code::INTERNAL_SERVER_ERROR,
        };
        Response {
            status,
            body: None,
            mime: literal!(Value::try_bytes(b"text/plain")),
            coding: Coding::Identity,
        }
    }
}

impl<'p, 'req, 'd, D, R: Copy + 'd> Emit<'req, 'd, D, R> for Response<'p, 'd> {
    type Kind = Polled<true>;
    type Stream = Body<'p, 'd>;
    type Bound = Unbounded;

    const BODY: payload::Kind = payload::Kind::Stream;

    fn consume<W: Transaction<'req, 'd, Self::Stream, R, Self::Kind>>(self, writer: W) -> W::Done {
        writer.stream::<Code>(
            self.status,
            (
                [
                    field::Entry::new(crate::header_name!("content-type"), self.mime),
                    field::Entry::new(
                        crate::header_name!("vary"),
                        literal!(Value::try_bytes(b"accept-encoding")),
                    ),
                ],
                self.coding
                    .encoding()
                    .map(|value| field::Entry::new(crate::header_name!("content-encoding"), value)),
            ),
            self.body,
        )
    }
}

fn content_type<'d>(name: &[u8]) -> Value<&'d [u8]> {
    let dot = name.iter().rposition(|&byte| byte == b'.');
    let ext = dot.and_then(|i| name.get(i + 1..)).unwrap_or_default();
    match ext {
        b"html" | b"htm" => literal!(Value::try_bytes(b"text/html; charset=utf-8")),
        b"css" => literal!(Value::try_bytes(b"text/css; charset=utf-8")),
        b"js" | b"mjs" => {
            literal!(Value::try_bytes(b"application/javascript; charset=utf-8"))
        }
        b"json" => literal!(Value::try_bytes(b"application/json")),
        b"svg" => literal!(Value::try_bytes(b"image/svg+xml")),
        b"webp" => literal!(Value::try_bytes(b"image/webp")),
        b"woff2" => literal!(Value::try_bytes(b"font/woff2")),
        b"png" => literal!(Value::try_bytes(b"image/png")),
        b"jpg" | b"jpeg" => literal!(Value::try_bytes(b"image/jpeg")),
        b"ico" => literal!(Value::try_bytes(b"image/x-icon")),
        b"txt" => literal!(Value::try_bytes(b"text/plain; charset=utf-8")),
        _ => literal!(Value::try_bytes(b"application/octet-stream")),
    }
}
