use sark_core::{
    body,
    request::{self, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    field::{
        head::Qualities,
        metadata::{map::record, packed},
    },
    request::{Discard, Fields, Form, Prefix, Source, span},
};
use std::convert::Infallible;

/// Borrowed HTTP/2 fields and body from their original owners.
pub struct Request<H = request::raw::Head<packed::Decoded>, B = ()> {
    head: H,
    pub body: B,
}

impl<'req, O: Source + 'req, B> Request<&'req request::raw::Head<packed::Decoded<O>>, B> {
    pub fn header(&self, name: &[u8]) -> Option<&'req [u8]> {
        self.head.owner().get(name)
    }

    pub fn path(&self) -> Option<&'req [u8]> {
        match self.head.form() {
            Form::Authority => None,
            _ => Some(self.head.borrow().path()),
        }
    }

    pub fn authority(&self) -> Option<&'req [u8]> {
        self.head.borrow().authority()
    }
}

impl Fields for Request {
    type Header = Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> Prefix<Self::Header> {
        Prefix::Miss(0)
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
        _: span::Span,
        _: Option<Qualities>,
    ) -> Result<(), Infallible> {
        match slot {}
    }
}

impl route::Schema for Request {
    type Query = query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Maybe;
    type View<'req, 'd, O: Source + 'req, B>
        = Request<&'req request::raw::Head<packed::Decoded<O>>, B>
    where
        'd: 'req;
}

impl<'d, B, Ranges: Copy + 'd> route::Project<'d, B, Ranges> for Request {
    type Error<'body> = Infallible;

    fn reject<'body>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        head: &'req request::raw::Head<packed::Decoded<O>>,
        body: B,
    ) -> Result<Self::View<'req, 'd, O, B>, Infallible>
    where
        'd: 'body,
        B: 'body,
    {
        Ok(Request { head, body })
    }
}
