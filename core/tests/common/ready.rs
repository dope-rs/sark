use core::{cell::Cell, num::NonZero};

use o3::buffer::{resident, segments::Shape};
use sark_core::{
    body::{self, credit},
    life, manifold::stream::Boundary, route,
};

pub const BYTES: &[u8] = b"abc";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Invalid;

pub struct Ready<'d> {
    pub released: credit::Amount,
    segments: Vec<resident::Shared<'d>>,
    finished: bool,
    outcome: Result<(), Invalid>,
    valid: &'d Cell<bool>,
}

impl<'d> Ready<'d> {
    pub fn new(outcome: Result<(), Invalid>, valid: &'d Cell<bool>) -> Self {
        Self {
            released: credit::Amount::default(),
            segments: Vec::new(),
            finished: false,
            outcome,
            valid,
        }
    }
}

impl<'d> route::TaskBuild<'d> for Ready<'d> {
    type Part = ();
    type Output = Vec<resident::Shared<'d>>;
    type StepError = Invalid;

    fn finish_input(&mut self, declared: usize) {
        self.valid.set(self.valid.get() && !self.finished && declared == 3);
        self.finished = true;
    }

    fn poll(&mut self, _: NonZero<usize>, _: Boundary) -> body::Step<(), Invalid> {
        self.valid.set(self.valid.get() && self.finished);
        body::Step::Ready { output: (), released: self.released }
    }

    fn finish(self, _: ()) -> Self::Output {
        self.segments
    }

    fn reject(_: Invalid) -> route::Reject {
        route::Reject::Internal
    }
}

impl<'d> route::Push<'d> for Ready<'d> {
    type Error = Invalid;

    fn observe<C: Copy, S: Copy, O: life::Observer<C, S>>(error: &Invalid, observer: &mut O) {
        observer.diagnostic(&("push", error));
    }

    fn reject_push(_: Invalid) -> route::Reject {
        route::Reject::Internal
    }

    fn push(&mut self, segments: Shape<resident::Shared<'d>>) -> Result<(), Invalid> {
        for segment in segments {
            self.segments.push(segment);
            self.outcome?;
        }
        Ok(())
    }
}

pub struct Failed<'d> {
    segments: Vec<resident::Shared<'d>>,
    released: credit::Amount,
    dropped: &'d Cell<(usize, usize)>,
    state: usize,
}

impl<'d> Failed<'d> {
    pub fn new(dropped: &'d Cell<(usize, usize)>, released: credit::Amount) -> Self {
        Self { segments: Vec::new(), released, dropped, state: 0 }
    }
}

impl<'d> route::TaskBuild<'d> for Failed<'d> {
    type Part = ();
    type Output = ();
    type StepError = Invalid;

    fn finish_input(&mut self, declared: usize) {
        self.state = declared;
    }

    fn poll(&mut self, budget: NonZero<usize>, _: Boundary) -> body::Step<(), Invalid> {
        self.state = budget.get();
        body::Step::Failed { released: self.released, error: Invalid }
    }

    fn finish(self, _: ()) {}

    fn reject(_: Invalid) -> route::Reject {
        route::Reject::Internal
    }
}

impl<'d> route::Push<'d> for Failed<'d> {
    type Error = Invalid;

    fn observe<C: Copy, S: Copy, O: life::Observer<C, S>>(error: &Invalid, observer: &mut O) {
        observer.diagnostic(error);
    }

    fn reject_push(_: Invalid) -> route::Reject {
        route::Reject::Internal
    }

    fn push(&mut self, segments: Shape<resident::Shared<'d>>) -> Result<(), Invalid> {
        self.segments.extend(segments);
        Ok(())
    }
}

impl Drop for Failed<'_> {
    fn drop(&mut self) {
        self.dropped.set((self.dropped.get().0 + 1, self.state));
    }
}
