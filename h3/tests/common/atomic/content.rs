use std::cell::Cell;

use o3::buffer::write::{Sink, consume};
use sark_http::payload::response::{Encode, bounded, exact};

pub struct Body<'a>(pub &'a Cell<usize>);

impl Encode for Body<'_> {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: Sink<Error = consume::Error>,
    {
        self.0.set(self.0.get() + 1);
        out.write_slice(b"body")
    }
}

impl exact::TryBody for Body<'_> {
    fn try_len(&self) -> Result<usize, exact::Overflow> {
        self.0.set(self.0.get() + 1);
        Ok(4)
    }
}

impl bounded::Body for Body<'_> {
    fn max_len(&self) -> usize {
        self.0.set(self.0.get() + 1);
        4
    }
}

pub struct Echo;

impl sark_http::request::Fields for Echo {
    type Header = sark_http::request::Discard;
    type RawHeaders = ();
    type Error = std::convert::Infallible;

    fn prefix(_: &[u8]) -> sark_http::request::Prefix<Self::Header> {
        sark_http::request::Prefix::Miss(0)
    }

    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }

    fn span(_: sark_http::field::metadata::map::record::Span<'_>) -> Option<Self::Header> {
        None
    }

    fn set(
        _: &mut (),
        slot: Self::Header,
        _: &[u8],
        _: sark_http::request::span::Span,
    ) -> Result<(), std::convert::Infallible> {
        match slot {}
    }
}

impl sark_core::route::Schema for Echo {
    type Query = sark_core::route::field::query::Discard;
    type RawParams = ();
    type Body = sark_core::body::Segmented;
    type Head = sark_core::request::raw::Values<()>;
    type Frame = sark_core::request::frame::proof::Maybe;
}

impl sark_core::route::Project for Echo {
    type Error<'req> = std::convert::Infallible;
    type View<'req, 'd> = sark_http::request::body::Ref<'req, 'd> where 'd: 'req;

    fn reject<'req>(error: std::convert::Infallible) -> sark_core::route::Reject {
        match error {}
    }

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        _: &'req (),
        body: sark_http::request::body::Ref<'body, 'd>,
    ) -> Result<Self::View<'req, 'd>, std::convert::Infallible> {
        Ok(body)
    }
}

impl sark_core::manifold::Route<bool> for Echo {
    type Request = Self;
    type Kind = sark_http::payload::response::dispatch::Sync;
    type Stream<'d> = sark_http::payload::response::dispatch::Never;
    type Response<'req, 'd> = sark_http::payload::response::Fixed<
        (), sark_http::request::body::Ref<'req, 'd>,
    > where 'd: 'req;

    fn invoke<'req, 'd, 'state>(
        body: sark_http::request::body::Ref<'req, 'd>,
        first: &'state bool,
    ) -> Self::Response<'req, 'd>
    where
        'state: 'req,
        'd: 'req,
    {
        let body = if *first {
            sark_http::request::body::Ref::from_slice(body.segment(0).expect("first segment"))
        } else {
            body
        };
        sark_http::payload::response::Fixed::new(sark_http::payload::response::status::Code::OK, (), body)
    }
}

pub struct Head;

impl sark_http::request::Fields for Head {
    type Header = sark_http::request::Discard;
    type RawHeaders = ();
    type Error = std::convert::Infallible;

    fn prefix(_: &[u8]) -> sark_http::request::Prefix<Self::Header> {
        sark_http::request::Prefix::Miss(0)
    }

    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }

    fn span(_: sark_http::field::metadata::map::record::Span<'_>) -> Option<Self::Header> {
        None
    }

    fn set(
        _: &mut (),
        slot: Self::Header,
        _: &[u8],
        _: sark_http::request::span::Span,
    ) -> Result<(), std::convert::Infallible> {
        match slot {}
    }
}

impl sark_core::route::Schema for Head {
    type Query = sark_core::route::field::query::Discard;
    type RawParams = ();
    type Body = sark_core::body::Discarded;
    type Head = sark_core::request::raw::Wire;
    type Frame = sark_core::request::frame::proof::Maybe;
}

impl sark_core::route::Project for Head {
    type Error<'req> = std::convert::Infallible;
    type View<'req, 'd> = &'req [u8] where 'd: 'req;

    fn reject<'req>(error: std::convert::Infallible) -> sark_core::route::Reject {
        match error {}
    }

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        head: &'req sark_core::request::raw::Parsed<sark_core::request::Head<&'head [u8]>, Self>,
        _: sark_core::body::Len,
    ) -> Result<Self::View<'req, 'd>, std::convert::Infallible> {
        Ok(*head.owner().owner())
    }
}

impl sark_core::manifold::Route<()> for Head {
    type Request = Self;
    type Kind = sark_http::payload::response::dispatch::Sync;
    type Stream<'d> = sark_http::payload::response::dispatch::Never;
    type Response<'req, 'd> = sark_http::payload::response::Fixed<(), &'req [u8]> where 'd: 'req;

    fn invoke<'req, 'd, 'state>(
        head: &'req [u8],
        _: &'state (),
    ) -> Self::Response<'req, 'd>
    where
        'state: 'req,
        'd: 'req,
    {
        sark_http::payload::response::Fixed::new(sark_http::payload::response::status::Code::OK, (), head)
    }
}

pub fn retained<'d>(
    source: o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
) -> sark_core::body::Body<o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>> {
    use sark_core::body::admit::{Length, Plan, Retention};
    let len = source.len();
    Plan::new(Retention::Retained, len, Length::Known(len))
        .try_finish(len, len, source)
        .expect("complete retained body")
}
