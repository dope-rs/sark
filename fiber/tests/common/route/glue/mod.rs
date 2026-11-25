use sark_core::route::Schema;
use sark_http::{
    field::head::AcceptEncoding,
    h1::{field, head::{self, line}},
    request::{Layout, span::Span},
};

#[sark_fiber::request]
pub struct HdrReq {
    #[header("x-token", default = "none")]
    pub x_token: Shared,
    #[header("accept-encoding")]
    pub encoding: Option<AcceptEncoding>,
}

#[sark_fiber::request]
pub struct ShortHdrReq {
    #[header("x", default = "")]
    pub x: Shared,
}

#[sark_fiber::request]
pub struct EncodingReq {
    #[header("accept-encoding", default = "")]
    pub accept_encoding: Shared,
}

#[sark_fiber::request]
pub struct Minimal {}

#[sark_fiber::request(full)]
pub struct Full {}

#[sark_fiber::request]
pub struct QueryReq {
    #[query("count", default = "0")]
    pub count: usize,
    #[query("limit", default = "0")]
    pub limit: u64,
    #[query("flag", default = "false")]
    pub flag: bool,
}

#[sark_fiber::request(ordered)]
pub struct Ordered {
    #[query("count", default = "0")]
    pub count: usize,
    #[query("limit", default = "0")]
    pub limit: u64,
}

pub enum Failure<R: Schema> {
    Line(line::error::Request),
    Head(head::Error<R::Error, core::convert::Infallible>),
}

pub fn try_request<R: Schema>(
    bytes: &[u8],
    max: usize,
) -> Result<Option<Layout>, Failure<R>> {
    let Some(request) = line::Request::parse(bytes).map_err(Failure::Line)? else {
        return Ok(None);
    };
    let cursor = field::Cursor::after(&request, max)
        .map_err(|cause| Failure::Head(head::Error::Syntax(cause)))?;
    let Some((_, fields)) = try_fields::<R, false>(bytes, cursor, request.version())
        .map_err(Failure::Head)? else {
        return Ok(None);
    };
    let (_, layout) = sark_h1::wire::head::admit(
        &request.metadata(), &fields, sark_h1::wire::head::method(&request),
    ).map_err(Failure::Head)?;
    Ok(Some(layout))
}

pub fn try_fields<R: Schema, const NEGOTIATE: bool>(
    bytes: &[u8],
    mut cursor: field::Cursor,
    version: line::Version,
) -> Result<Option<(R::RawHeaders, head::request::Fields)>, head::Error<R::Error, core::convert::Infallible>> {
    let mut raw = R::RawHeaders::default();
    let mut fields = head::request::Fields::default();
    let end = field::read::<R, (), NEGOTIATE>(
        &mut raw, &mut (), &mut fields, &mut Default::default(),
        &mut cursor, bytes, version,
    )?;
    Ok(end.map(|_| (raw, fields)))
}

pub mod agnostic;

pub mod hello;
pub mod timer;

pub mod storage;

pub mod guard;

pub mod hygiene;

/// Observes values retained by the generated schema without exposing its raw fields.
pub trait Captured {
    type Output;
    fn captured(&self) -> Self::Output;
}

impl Captured for EncodingReqHeadersRaw {
    type Output = Option<Span>;
    fn captured(&self) -> Self::Output {
        self.accept_encoding
    }
}

impl Captured for ShortHdrReqHeadersRaw {
    type Output = Option<Span>;
    fn captured(&self) -> Self::Output {
        self.x
    }
}

pub mod empty;
pub mod task;
