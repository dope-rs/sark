use sark_http::{field::head::Qualities, request::span::Span};

#[sark_fiber::request]
pub struct HdrReq {
    #[header("x-token", default = "none")]
    pub x_token: Shared,
    #[header("accept-encoding")]
    pub encoding: Option<Qualities>,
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
