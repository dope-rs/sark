use std::{num::NonZero, task};

use crate::{Failure, Safety, protocol::response, reply};
use dope::core::executor::task::{
    Fiber,
    context::{Context, Continue, PollCall},
};
use o3::buffer::{resident, segments, storage};
use o3::mem;

pub(crate) trait Events<'d>: Unpin {
    type Error;

    fn attempted(&mut self, attempt: NonZero<u8>);

    fn poll_next(
        &mut self,
        context: &mut Context<'_, 'd>,
    ) -> task::Poll<Option<Result<response::Event<'d>, Failure<Self::Error>>>>;
}

impl<'app, 'd, S> Head<'app, 'd, S> {
    pub(crate) fn new(
        stream: S,
        pool: &'app segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Self {
        Self {
            state: mem::raw::Storage::filled((stream, pool), ()),
        }
    }
}

/// Reads until the response head is complete.
#[must_use = "a response head is not read unless this fiber is polled"]
pub(crate) struct Head<'app, 'd, S> {
    state: mem::raw::Storage<(
        S,
        &'app segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    )>,
}

impl<'app, 'd, S: Events<'d>> Fiber<'d> for Head<'app, 'd, S> {
    type Output = Result<(S, reply::Scoped<'app, 'd>), Failure<S::Error>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let Some(mut state) = this.get_mut().state.occupied() else {
            return task::Poll::Pending;
        };
        let failure = loop {
            let (stream, pool) = state.get_mut();
            match task::ready!(stream.poll_next(context)) {
                Some(Ok(event)) => {
                    match reply::Scoped::try_head(pool, event) {
                        Ok(Some(response)) => {
                            let ((stream, _), _) = state.take();
                            return task::Poll::Ready(Ok((stream, response)));
                        }
                        Ok(None) => {}
                        Err(error) => {
                            break Failure::new(error.generalize(), Safety::PossiblyCommitted);
                        }
                    }
                    if let Continue::Exhausted = context.try_continue() {
                        return task::Poll::Pending;
                    }
                }
                Some(Err(error)) => break error,
                None => {
                    break Failure::new(
                        reply::Scoped::missing_head().generalize(),
                        Safety::PossiblyCommitted,
                    );
                }
            }
        };
        state.clear();
        task::Poll::Ready(Err(failure))
    }
}

/// Reads the body and trailers of a response whose head is already complete.
#[must_use = "a response body is not read unless this fiber is polled"]
pub(crate) struct Body<'app, 'd, S> {
    stream: S,
    assembly: mem::raw::Storage<reply::Scoped<'app, 'd>>,
}

impl<'app, 'd, S> Body<'app, 'd, S> {
    pub(crate) fn new(stream: S, assembly: reply::Scoped<'app, 'd>) -> Self {
        Self {
            stream,
            assembly: mem::raw::Storage::filled(assembly, ()),
        }
    }
}

impl<'app, 'd, S: Events<'d>> Fiber<'d> for Body<'app, 'd, S> {
    type Output = Result<reply::Scoped<'app, 'd>, Failure<S::Error>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let Some(mut assembly) = this.assembly.occupied() else {
            return task::Poll::Pending;
        };
        let failure = loop {
            match task::ready!(this.stream.poll_next(context)) {
                Some(Ok(event)) => {
                    if let Err(error) = assembly.get_mut().accept(event) {
                        break Failure::new(error.generalize(), Safety::PossiblyCommitted);
                    }
                    if let Continue::Exhausted = context.try_continue() {
                        return task::Poll::Pending;
                    }
                }
                Some(Err(error)) => break error,
                None => return task::Poll::Ready(Ok(assembly.take().0)),
            }
        };
        assembly.clear();
        task::Poll::Ready(Err(failure))
    }
}
