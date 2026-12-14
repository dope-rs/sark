//! Response state, encoding, and ownership handoff.

use o3::buffer::{
    self,
    resident::bound::{AtMost, Unbounded},
    segments,
    storage::{self, inline},
    write::{self, Sink, consume},
};

use std::{
    borrow::{BorrowMut, Cow},
    convert::Infallible,
    marker::PhantomData,
};

use crate::http::{
    field::{self, Lower},
    payload::{self, fixed},
};
use headers::{Application, list::List};
use status::Code;

mod body;
pub mod bounded;
pub mod declared;
pub mod dispatch;
pub mod encoded;
pub mod exact;
pub mod headers;
pub mod status;

pub use body::Body;

pub trait Destination<'place, 'd, S, Ranges: Copy + 'd = ()> {
    type Place;
    type Stored;

    fn empty(place: Self::Place) -> Self::Stored;
    fn owned(place: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored;
    fn allocated(place: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored;
    fn shared<const COPIED: bool>(
        place: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored;
    fn retained<const INPUT: bool>(
        place: Self::Place,
        body: segments::raw::Data<'d, (), Ranges>,
    ) -> Self::Stored;
    fn fixed<const DEFERRED: bool>(
        place: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored;
}

pub struct Output<H, B, F = Fixed> {
    pub status: Code,
    pub fields: H,
    pub body: B,
    form: PhantomData<fn() -> F>,
}

impl<H: Copy> Copy for Output<H, fixed::Body<'_>, Static> {}
impl<H: Copy> Clone for Output<H, fixed::Body<'_>, Static> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<H, B, F> Output<H, B, F> {
    pub fn new(status: Code, fields: H, body: B) -> Self {
        Self {
            status,
            fields,
            body,
            form: PhantomData,
        }
    }
}

pub enum Fixed {}
pub enum Static {}
pub struct Encoded<const EXACT: bool>;

impl<const EXACT: bool> Encoded<EXACT> {
    pub fn write(
        self,
        body: impl Encode,
        mut target: write::raw::Slice<'_, impl BorrowMut<usize>>,
    ) -> Result<usize, storage::BuildError<consume::Error>> {
        if EXACT
            && let Some(init) = body.initializer()
            && let Some(written) = target.try_fill(init)
        {
            return Ok(written);
        }
        body.encode(&mut target.reborrow())
            .map_err(storage::BuildError::Build)?;
        let written = target.len();
        if EXACT {
            target.try_complete().map_err(storage::BuildError::Length)?;
        }
        Ok(written)
    }
}

impl Encoded<false> {
    pub fn build(
        self,
        body: impl Encode,
        limit: usize,
    ) -> Result<storage::Owned, storage::BuildError<consume::Error>> {
        use encoded::Prepared as _;

        (limit, body).build()
    }
}

impl Encoded<true> {
    pub fn append(
        self,
        body: impl Encode,
        mut out: inline::Append<'_>,
    ) -> Result<(), storage::BuildError<consume::Error>> {
        self.write(body, write::raw::Slice::new(out.as_mut()))?;
        out.commit();
        Ok(())
    }

    pub fn build(
        self,
        body: impl Encode,
        len: usize,
    ) -> Result<storage::Exact, storage::BuildError<consume::Error>> {
        storage::Exact::try_from(Encoded::<false>.build(body, len)?)
            .map_err(storage::BuildError::Length)
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, H: field::Source<Application>, B: Body<'d, Ranges>>
    dispatch::Emit<'req, 'd, D, Ranges> for Output<H, B, Fixed>
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = Unbounded;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.fixed::<Code, _, _>(self.status, self.fields, self.body)
    }
}

impl<'body: 'd, 'req, 'd, Ranges: Copy + 'd, D, H: field::Source<Application>>
    dispatch::Emit<'req, 'd, D, Ranges> for Output<H, fixed::Body<'body>, Static>
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Static;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.statics::<Code, _>(self.status, self.fields, self.body)
    }
}

/// Fixed array response with an explicit representation length in HTTP/2.
impl<'body: 'd, 'req, 'd, Ranges: Copy + 'd, D, H: field::Source<Application>, const N: usize>
    dispatch::Emit<'req, 'd, D, Ranges> for Output<H, &'body [u8; N], Static>
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Static;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.sized_static::<Code, _, N>(self.status, self.fields, self.body)
    }
}

impl<
    'req,
    'd,
    Ranges: Copy + 'd,
    D,
    H: field::Source<Application>,
    B: encoded::Source<EXACT>,
    const EXACT: bool,
> dispatch::Emit<'req, 'd, D, Ranges> for Output<H, B, Encoded<EXACT>>
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = Unbounded;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        writer.encoded::<EXACT, Code>(self.status, self.fields, self.body)
    }
}

/// Request methods whose semantics affect response content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Method {
    Other,
    Head,
    Connect,
}

impl Method {
    pub fn from_bytes(method: &[u8]) -> Self {
        match method.len() {
            4 if method == b"HEAD" => Self::Head,
            7 if method == b"CONNECT" => Self::Connect,
            0..=3 | 5..=6 | 8.. => Self::Other,
            4 | 7 => Self::Other,
        }
    }
}

/// Protocol-independent content semantics of a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Content {
    /// Content and body-length framing fields are forbidden.
    Forbidden,
    /// Content is omitted, but representation length metadata is permitted.
    Suppressed,
    /// A successful CONNECT establishes a tunnel rather than message content.
    Tunnel,
    /// Content must be empty, while empty-message framing is permitted.
    Empty,
    Allowed,
}

impl Content {
    pub const fn new(method: Method, status: u16) -> Self {
        if matches!(method, Method::Connect) && status >= 200 && status < 300 {
            Self::Tunnel
        } else if status < 200 || status == 204 {
            Self::Forbidden
        } else if matches!(method, Method::Head) || status == 304 {
            Self::Suppressed
        } else if status == 205 {
            Self::Empty
        } else {
            Self::Allowed
        }
    }

    pub const fn allows_data(self) -> bool {
        matches!(self, Self::Allowed | Self::Tunnel)
    }

    fn has_length(self, status: Code) -> bool {
        self == Self::Allowed || self == Self::Suppressed && status != Code::RESET_CONTENT
    }

    pub fn sized_static<'field, const N: usize>(
        self,
        status: Code,
        body: &[u8; N],
    ) -> (Option<field::Entry<'field>>, fixed::Body<'_>) {
        let length = self
            .has_length(status)
            .then_some(field::Entry::fixed_len::<N>());
        (
            length,
            fixed::Body::new(if self.allows_data() { body } else { &[] }),
        )
    }

    pub fn is_counted<S: dispatch::Source<Kind>, Kind>(self, status: Code) -> bool {
        S::remaining(&mut S::Count::default()).is_some() && self.has_length(status)
    }

    pub fn length<S: dispatch::Source<Kind>, Kind>(
        self,
        status: Code,
        source: Option<&S>,
    ) -> Option<u64> {
        if self.is_counted::<S, Kind>(status) {
            Some(source.map_or(0, S::length))
        } else {
            None
        }
    }
}

/// Consumes one body into the admitted output without repeating its size check.
pub trait Encode: Sized {
    /// Upper bound for the admitted encoding limit, or usize::MAX when unknown.
    const MAX_LEN: usize = usize::MAX;

    /// Supplies the same encoding through an exact initializer when available.
    fn initializer(&self) -> Option<impl buffer::raw::Initializer + '_> {
        None::<&[u8; 0]>
    }

    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Init<Error = consume::Error>;
}

impl Encode for Infallible {
    fn encode<W: Sink<Error = consume::Error>>(self, _: &mut W) -> Result<(), consume::Error> {
        match self {}
    }
}

impl<const SHORT: bool> Encode for write::Digits<SHORT> {
    const MAX_LEN: usize = if SHORT { 2 } else { 20 };

    fn initializer(&self) -> Option<impl buffer::raw::Initializer + '_> {
        Some(self)
    }

    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Init<Error = consume::Error>,
    {
        out.try_init(&self)?;
        Ok(())
    }
}

pub struct Response<'field, B = [u8; 0], T = (), S = Code, N = Lower<Cow<'field, str>, Application>>
{
    status: S,
    headers: List<'field, N>,
    trailers: T,
    body: B,
}

impl<'field, B, T, S, N> Response<'field, B, T, S, N> {
    pub fn status(&self) -> S
    where
        S: Copy,
    {
        self.status
    }

    pub fn headers(&self) -> &List<'field, N> {
        &self.headers
    }

    pub fn body(&self) -> &B {
        &self.body
    }

    pub fn with_body<U>(self, body: U) -> Response<'field, U, T, S, N> {
        Response {
            status: self.status,
            headers: self.headers,
            trailers: self.trailers,
            body,
        }
    }
}

impl<'field, B, S, N> Response<'field, B, List<'field>, S, N> {
    pub fn trailers(&self) -> &List<'field> {
        &self.trailers
    }
}

impl<'field, B> Response<'field, B, List<'field>, Code, Lower<Cow<'field, [u8]>>> {
    pub fn collected(status: Code, headers: List<'field>, body: B, trailers: List<'field>) -> Self {
        Self {
            status,
            headers,
            trailers,
            body,
        }
    }
}

impl Response<'_, [u8; 0]> {
    pub fn new(status: Code) -> Self {
        Self {
            status,
            headers: List::new(),
            trailers: (),
            body: [],
        }
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, B> dispatch::Emit<'req, 'd, D, Ranges>
    for Response<'_, B, (), Code>
where
    B: Body<'d, Ranges>,
{
    type Kind = dispatch::Sync;
    type Stream = dispatch::Never;
    type Bound = Unbounded;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: dispatch::Transaction<'req, 'd, dispatch::Never, Ranges>>(
        self,
        writer: W,
    ) -> W::Done {
        let Self {
            status,
            headers,
            trailers: (),
            body,
        } = self;
        writer.fixed::<Code, _, _>(status, headers, body)
    }
}

const _: () = assert!(
    core::mem::size_of::<Response<'static, [u8; 0]>>()
        < core::mem::size_of::<Response<'static, [u8; 0], List<'static>, status::Code>>()
);
