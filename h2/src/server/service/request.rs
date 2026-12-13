use sark_core::{
    body,
    request::{binding::Head, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    field::metadata::packed,
    request::{Form, Source, Unselected},
};
use std::convert::Infallible;

/// Borrowed HTTP/2 fields and body from their original owners.
pub struct Request<H = Head<packed::Decoded>, B = ()> {
    head: H,
    pub body: B,
}

impl<'req, O: Source + 'req, B> Request<&'req Head<packed::Decoded<O>>, B> {
    pub fn header(&self, name: &[u8]) -> Option<&'req [u8]> {
        self.head.owner().get(name)
    }

    pub fn path(&self) -> Option<&'req [u8]> {
        match self.head.form() {
            Form::Authority => None,
            _ => Some(self.head.path()),
        }
    }

    pub fn authority(&self) -> Option<&'req [u8]> {
        self.head.authority()
    }
}

impl Unselected for Request {
    type Storage = ();
    type Failure = Infallible;
}

impl route::Schema for Request {
    type Query = query::Discard;
    type RawParams = ();
    type Body = body::Segmented;
    type Head = packed::Decoded;
    type Frame = proof::Plan;
    type View<'req, 'd, O: Source + 'req, B>
        = Request<&'req Head<packed::Decoded<O>>, B>
    where
        'd: 'req;
}

impl<'d, B, Ranges: Copy + 'd> route::Project<'d, B, Ranges> for Request {
    type Error<'body> = Infallible;

    fn reject<'body>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        head: &'req Head<packed::Decoded<O>>,
        body: B,
    ) -> Result<Self::View<'req, 'd, O, B>, Infallible>
    where
        'd: 'body,
        B: 'body,
    {
        Ok(Request { head, body })
    }
}
