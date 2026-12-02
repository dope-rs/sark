use core::convert::Infallible;
use sark_http::request::Id;

use super::{Own, Project, Reject, Schema, field};
use crate::{
    body,
    request::{frame::proof, raw::Values},
};

impl Schema for () {
    type Head = Values<()>;
    type Query = field::query::Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Maybe;
    type View<'req, 'd, O: sark_http::request::Source + 'req, B>
        = ()
    where
        'd: 'req;
}

impl<'d, 'value, V, Ranges: Copy + 'd> Project<'d, &'value mut V, Ranges> for () {
    type Error<'body> = Infallible;

    fn reject<'body>(error: <Self as Project<'d, &'value mut V, Ranges>>::Error<'body>) -> Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: sark_http::request::Source + 'req>(
        _: &'req (),
        _: &'value mut V,
    ) -> Result<
        Self::View<'req, 'd, O, &'value mut V>,
        <Self as Project<'d, &'value mut V, Ranges>>::Error<'body>,
    >
    where
        'd: 'body,
        &'value mut V: 'body,
    {
        Ok(())
    }
}

impl<'d, I: Copy, R: Copy> Own<'d, I, R> for () {
    type Fields = ();
    type Codec = ();
    type Ready = ();
    type Input = ();
    type Error = Infallible;

    fn empty_task() -> Option<Self::Ready> {
        Some(())
    }
    fn reject(error: Infallible) -> Reject {
        match error {}
    }
    fn fields(_: (), _: Id<'d>) -> Result<(), Infallible> {
        Ok(())
    }
    fn finish(_: (), _: body::Len, _: usize, _: Id<'d>) {}
    fn buffered(_: (), _: Id<'d>, _: body::Body<'d, (), I, R, body::admit::Buffered>) {}
}
