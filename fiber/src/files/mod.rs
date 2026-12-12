pub mod body;
mod cache;
mod response;
pub use response::Response;

use std::{num::NonZero, ops::ControlFlow, path::PathBuf, task::Poll};

use dope::{
    core::{
        BranchError, Errno,
        dope_sys::io::file::Kind,
        driver::{
            route::KeyTag,
            settings::{Resource, claim, errors},
        },
        executor::task::{Fiber, PollFn},
        io::fs,
    },
    manifold::file::read::{self, Opening},
};
use fs::{
    open,
    path::{self, Component, Name, Relative, RelativeOpenError},
};
use o3::{
    alloc::VecExt as _,
    base::cell::region,
    buffer::{
        resident,
        storage::{self, alloc},
    },
    mem::{Rejected, credit, rc},
};
use sark_http::{
    field::{Value, head::Qualities, text::Ascii},
    literal,
    payload::response::status::Code,
};

use body::{Body, Method, Mode};
use response::{Mime, content_type, mime};

pub const CHUNK: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(16 * 1024 - 1);
pub const CHUNK_BYTES: usize = CHUNK.get();

pub struct Layout<const ROUTE: u8> {
    reader: read::Layout<KeyTag<ROUTE>>,
    bytes: usize,
}

#[derive(Clone, Copy)]
pub struct Budgets<'d> {
    pub stream: resident::Budget<'d>,
    cache: Option<resident::Budget<'d>>,
}

impl<const ROUTE: u8> Layout<ROUTE> {
    pub fn try_new(count: NonZero<u32>, bytes: usize) -> Result<Self, read::CreateError> {
        Ok(Self {
            reader: read::Layout::try_new(count)?,
            bytes,
        })
    }

    pub fn install<'d, P, N>(
        &self,
        seed: region::Seed<'d, P, N>,
        domains: &'d mut <Self as Resource>::Domains,
    ) -> Result<
        (read::Storage<'d, KeyTag<ROUTE>>, Budgets<'d>),
        BranchError<read::CreateError, resident::Reuse>,
    > {
        let storage = self.reader.try_storage().map_err(BranchError::First)?;
        let (seed, leaf) = seed.split();
        let stream = domains
            .0
            .try_budget(self.bytes, seed)
            .map_err(BranchError::Second)?
            .any();
        let cache = domains
            .1
            .first_mut()
            .map(|domain| {
                domain
                    .try_budget(cache::CAPACITY, leaf)
                    .map(resident::Budget::any)
            })
            .transpose()
            .map_err(BranchError::Second)?;
        Ok((storage, Budgets { stream, cache }))
    }
}

impl<const ROUTE: u8> Resource for Layout<ROUTE> {
    type Domains = (
        resident::Domain,
        [resident::Domain; cache::SUPPORTED as usize],
    );

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.reader.include_in(needs)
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
    const GZIP: Value<&'static [u8]> = literal!(Value::try_bytes(b"gzip"));
    const BR: Value<&'static [u8]> = literal!(Value::try_bytes(b"br"));
    const SUFFIX_LEN: usize = 3;
    const MAX_LEN: usize = if Self::GZIP.get().len() > Self::BR.get().len() {
        Self::GZIP.get().len()
    } else {
        Self::BR.get().len()
    };

    fn suffix<'a>(self) -> Option<Component<'a>> {
        const GZIP: &[u8; Coding::SUFFIX_LEN] = b".gz";
        const BR: &[u8; Coding::SUFFIX_LEN] = b".br";
        match self {
            Self::Identity => None,
            Self::Gzip => Some(literal!(Component::parse_bytes(GZIP))),
            Self::Br => Some(literal!(Component::parse_bytes(BR))),
        }
    }

    fn encoding<'a>(self) -> Option<Value<&'a [u8]>> {
        match self {
            Self::Identity => None,
            Self::Gzip => Some(Self::GZIP),
            Self::Br => Some(Self::BR),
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
        budgets: Budgets<'d>,
    ) -> Result<Mount<'p, 'd, PRECOMPRESSED>, open::Error> {
        let dir = fs::Dir::open(&self.0)?;
        Ok(Mount {
            cache: cache::Cache::try_new(&dir, budgets.cache),
            directory: dir,
            port,
            budget: budgets.stream,
        })
    }
}

pub struct Mount<'p, 'd, const PRECOMPRESSED: bool = false> {
    directory: fs::Dir,
    port: &'p read::Port<'d>,
    budget: resident::Budget<'d>,
    cache: Option<Box<cache::Cache<'d>>>,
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
    ) -> impl Fiber<'d, Output = Response<'p, 'd, HEAD>>
    where
        Method<HEAD>: Mode<'p, 'd>,
    {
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
    ) -> impl Fiber<'d, Output = Result<Response<'p, 'd, HEAD>, Error>>
    where
        Method<HEAD>: Mode<'p, 'd>,
    {
        let Request { file, encoding, .. } = request;
        crate::fiber! { 'd => async move {
            let absent = (0, Coding::Identity);
            let raw = file.as_ref();
            let fill = if let Some(cache) = &self.cache && raw.len() <= usize::from(u8::MAX) {
                let now = PollFn::new(|context| {
                    Poll::Ready(context.driver().driver_ref().clock().now())
                })
                .await;
                match cache.find(raw, encoding, now) {
                    cache::Lookup::Hit(entry) => {
                        return Ok(Response {
                            status: Code::OK,
                            body: Method::<HEAD>::memory(entry.data, entry.length),
                            mime: entry.mime,
                            coding: entry.coding,
                        });
                    }
                    cache::Lookup::Miss(key) => Some((cache, key)),
                    cache::Lookup::Unavailable => None,
                }
            } else {
                None
            };
            let ((mut open, mut coding, mut next, mut last), mime, direct) =
                match Relative::parse_until::<b'%'>(raw) {
                    ControlFlow::Break(first) => {
                        let path = Relative::parse_owned(decode(raw, first)?).map_err(Error::Path)?;
                        let mime = Mime::Value(content_type(path.leaf()));
                        (self.select(path, encoding)?, mime, false)
                    }
                    ControlFlow::Continue(path) => {
                        let path = path.map_err(Error::Path)?;
                        let mime = Mime::Leaf(path.leaf());
                        let direct = path.leaf().len() == raw.len();
                        (self.select(path, encoding)?, mime, direct)
                    }
                };
            loop {
                let mut retry = None;
                if let Some(opened) = Opening::new(self.port, open).await?.finish(&mut retry)? {
                    let mime = mime.resolve();
                    let opened = if !HEAD && direct && let Some((cache, key)) = fill
                        && opened.1.is_regular()
                    {
                        let (file, kind, length) = opened;
                        match cache.prepare(file, length) {
                            Ok((request, _filling)) => {
                                let data = cache::read(self.port, request, length).await?;
                                let asset = cache::Asset { data, length, mime, coding };
                                cache.publish(key, &asset);
                                let body = Method::<HEAD>::memory(asset.data, length);
                                return Ok(Response { status: Code::OK, body, mime, coding });
                            }
                            Err(file) => (file, kind, length),
                        }
                    } else {
                        opened
                    };
                    let body = regular::<HEAD>(opened, self.port, self.budget)?;
                    return Ok(Response { status: Code::OK, body, mime, coding });
                }
                let choice = if let Some(other) = last.take() {
                    let (first, second) = prefer(next, other);
                    next = second;
                    first
                } else {
                    std::mem::replace(&mut next, absent)
                };
                let (1.., selected) = choice else { return Err(Error::NotAcceptable); };
                coding = selected;
                let Some(request) = retry else { unreachable!("retry"); };
                open = request;
                open.try_suffix(coding.suffix()).map_err(Error::Confine)?;
            }
        } }
    }

    pub fn open(
        &self,
        name: &[u8],
    ) -> Result<
        impl Fiber<'d, Output = Result<Option<Body<'p, 'd>>, Error>> + use<'p, 'd, PRECOMPRESSED>,
        Error,
    > {
        let open = self
            .opening(Relative::parse(name).map_err(Error::Path)?, None)
            .map_err(|error| Error::Confine(error.discard()))?;
        let port = self.port;
        let budget = self.budget;
        Ok(crate::fiber! { 'd => async move {
            let Some(opened) = Opening::new(port, open).await?.finish(&mut None)? else {
                unreachable!("identity")
            };
            regular::<false>(opened, port, budget)
        } })
    }

    fn select<T: Name>(
        &self,
        path: Relative<T>,
        encoding: Option<Qualities>,
    ) -> Result<(fs::raw::OpenRequest, Coding, Choice, Option<Choice>), Error> {
        let identity = (encoding.unwrap_or_default().identity(), Coding::Identity);
        let absent = (0, Coding::Identity);
        let (choice, next, last) = if PRECOMPRESSED && let Some(weights) = encoding {
            let (sidecar, other) =
                prefer((weights.br(), Coding::Br), (weights.gzip(), Coding::Gzip));
            let (first, second) = prefer(sidecar, identity);
            (first, second, Some(other))
        } else {
            (identity, absent, None)
        };
        let (1.., coding) = choice else {
            return Err(Error::NotAcceptable);
        };
        match self.opening(path, coding.suffix()) {
            Ok(open) => Ok((open, coding, next, last)),
            Err(rejected) => {
                let (path, cause) = rejected.into_parts();
                if !matches!(cause, RelativeOpenError::Length { .. }) || coding == Coding::Identity
                {
                    return Err(Error::Confine(cause));
                }
                if identity.0 == 0 {
                    return Err(Error::NotAcceptable);
                }
                let open = self
                    .opening(path, None)
                    .map_err(|error| Error::Confine(error.discard()))?;
                Ok((open, Coding::Identity, absent, None))
            }
        }
    }

    fn opening<T: Name>(
        &self,
        path: Relative<T>,
        suffix: Option<Component<'_>>,
    ) -> Result<fs::raw::OpenRequest, Rejected<Relative<T>, RelativeOpenError>> {
        path.open(
            &self.directory,
            suffix,
            open::Options::new(open::Access::Read).nonblock(),
        )
    }
}

type Choice = (u16, Coding);

fn prefer(left: Choice, right: Choice) -> (Choice, Choice) {
    if left >= right {
        (left, right)
    } else {
        (right, left)
    }
}

fn decode(name: &[u8], first: usize) -> Result<Vec<u8>, Error> {
    const ESCAPE_REDUCTION: usize = 2;
    let mut decoded = Vec::try_new(name.len() + Coding::SUFFIX_LEN + 1 - ESCAPE_REDUCTION)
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
    Ok(decoded)
}

fn regular<'p, 'd, const HEAD: bool>(
    (file, kind, length): (fs::File, Kind, fs::Len),
    port: &'p read::Port<'d>,
    budget: resident::Budget<'d>,
) -> Result<Option<<Method<HEAD> as Mode<'p, 'd>>::Body>, Error>
where
    Method<HEAD>: Mode<'p, 'd>,
{
    if !kind.is_regular() {
        return Err(Error::Kind(kind));
    }
    Method::<HEAD>::prepare(file, length, port, budget)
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
    Retain(rc::Error),
}

impl<T> From<Rejected<T, read::Admission>> for Error {
    fn from(rejected: Rejected<T, read::Admission>) -> Self {
        Self::Admission(rejected.discard())
    }
}

impl From<read::Admission> for Error {
    fn from(error: read::Admission) -> Self {
        Self::Admission(error)
    }
}

impl From<read::OpenError> for Error {
    fn from(error: read::OpenError) -> Self {
        match error {
            read::OpenError::Open(cause) => Self::Open(cause),
            read::OpenError::Metadata(cause) => Self::Metadata(cause),
            read::OpenError::Closed => Self::Admission(read::Admission::Closed),
        }
    }
}

impl Error {
    pub fn response<'p, 'd, const HEAD: bool>(self) -> Response<'p, 'd, HEAD>
    where
        Method<HEAD>: Mode<'p, 'd>,
    {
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
            Self::Retain(_) => Code::SERVICE_UNAVAILABLE,
            _ => Code::INTERNAL_SERVER_ERROR,
        };
        Response {
            status,
            body: None,
            mime: literal!(mime(b"text/plain")),
            coding: Coding::Identity,
        }
    }
}
