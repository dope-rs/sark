use core::{convert::Infallible, num::NonZero};
use o3::buffer::{resident, segments::{Count, Shape}};
use sark_http::request::Id;

use super::{Own, Project, Reject, Schema, Streaming, TaskBuild, field};
use crate::{
    body::{self, admit, credit::Amount, flow::Construction, stream::Stream},
    manifold::stream::Boundary,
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
    type Mode = Streaming;
    type Ready<'d> = ();
    type Input<'d> = ();
    type Error<'d> = Infallible;
    type TaskBuilder<'d> = ();
    type Receiver<'d> = Stream<Construction<'d, ()>>;

    fn empty_task<'d>() -> Option<Self::Ready<'d>> {
        Some(())
    }

    fn reject<'d>(error: Infallible) -> Reject {
        match error {}
    }

    fn buffered<'d>(_: (), _: Id<'d>, _: body::Body<Shape<resident::Shared<'d>>>) {}

    fn start_task<'d>(
        _: (),
        _: Id<'d>,
        _: body::Body<Shape<resident::Shared<'d>>>,
    ) -> Result<(), Infallible> {
        Ok(())
    }

    fn start_stream<'d>(_: (), _: Id<'d>) -> Result<(), Infallible> {
        Ok(())
    }

    fn start_receive<'d>(
        _: (),
        _: Id<'d>,
        open: admit::Track<admit::Open>,
    ) -> Result<Self::Receiver<'d>, Infallible> {
        Ok(Stream::new(open, Construction::new(())))
    }
}

impl<'d> TaskBuild<'d> for () {
    type Part = ();
    type Output = ();
    type StepError = Infallible;

    fn reject(error: Infallible) -> Reject {
        match error {}
    }

    fn poll(&mut self, _: NonZero<usize>, input: Boundary) -> body::Step<(), Infallible> {
        let released = Amount::new(0, Count::EMPTY);
        match input {
            Boundary::More => body::Step::NeedInput { released },
            Boundary::End => body::Step::Ready { output: (), released },
        }
    }

    fn finish(self, _: ()) {}
}
