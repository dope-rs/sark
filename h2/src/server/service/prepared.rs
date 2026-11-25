use std::convert::Infallible;

use sark_core::{
    body,
    decode::{exec, request, state},
    request::{Head, frame::proof},
    route,
};
use sark_http::{
    field::metadata::{map::record, packed, section::storage::Bytes},
    request::{self as http_request, body::Ref},
};

#[doc(hidden)]
pub struct Prepared {
    head: Head<packed::Decoded<Bytes>>,
}

impl Prepared {
    pub(super) fn new(head: Head<packed::Decoded>) -> Self {
        Self { head: head.into() }
    }

    pub(super) fn into_head(self) -> Head<packed::Decoded<Bytes>> {
        self.head
    }
}

impl<'d> request::Prepared<'d> for Prepared {
    type Execution = exec::Sync;
    type Family = state::Uniforms<Self>;
}

impl http_request::Fields for Prepared {
    type Header = http_request::Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> http_request::Prefix<Self::Header> {
        http_request::Prefix::Miss(0)
    }

    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }

    fn span(_: record::Span<'_>) -> Option<Self::Header> {
        None
    }

    fn set(
        _: &mut (),
        slot: Self::Header,
        _: &[u8],
        _: http_request::span::Span,
    ) -> Result<(), Infallible> {
        match slot {}
    }
}

impl route::Schema for Prepared {
    type Query = route::field::query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Maybe;
}

impl route::Project for Prepared {
    type Error<'req> = Infallible;
    type View<'req, 'd> = super::Request<'req, 'd>
    where 'd: 'req;

    fn reject<'req>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        head: &'req Head<packed::Decoded<&'head [u8]>>,
        body: Ref<'body, 'd>,
    ) -> Result<Self::View<'req, 'd>, Infallible> {
        Ok(super::Request::new(head, body))
    }
}
