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
    type Body = body::Discarded;
    type Frame = proof::Maybe;
}

impl Project for () {
    type Error<'req> = Infallible;
    type View<'req, 'd> = () where 'd: 'req;

    fn reject<'req>(error: <Self as Project>::Error<'req>) -> Reject {
        match error {}
    }

    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        _: &(),
        _: <Self::Body as body::Policy>::Ready<'body, 'd>,
    ) -> Result<Self::View<'req, 'd>, <Self as Project>::Error<'body>> {
        Ok(())
    }
}

impl Own for () {
    type Fields<'d> = ();
    type Codec<'d> = ();
    type Ready<'d> = ();
    type Input<'d> = ();
    type Error<'d> = Infallible;

    fn empty_task<'d>() -> Option<Self::Ready<'d>> {
        Some(())
    }

    fn reject<'d>(error: Infallible) -> Reject {
        match error {}
    }

    fn fields<'d>(_: (), _: Id<'d>) -> Result<(), Infallible> {
        Ok(())
    }

    fn finish<'d>(_: (), _: body::Len, _: usize, _: Id<'d>) {}

    fn buffered<'d>(_: (), _: Id<'d>, _: body::Body<'d, Self::Codec<'d>>) {}
}
