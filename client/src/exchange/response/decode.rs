use std::convert::Infallible;

use crate::{Failure, Safety, exchange::timeout, reply};
use dope::core::driver::schedule::clock::Check;
use dope::core::executor::task::{Fiber, PollFn, context::Context, time::budget};
use reply::decode::Decoder;
use sark_http::payload::compress::inflate::Checked;

pub(in crate::exchange) fn scoped<'app, 'd, E>(
    decoder: &'app Decoder<'d>,
    response: reply::Scoped<'app, 'd>,
    bound: Check<'d, budget::Elapsed>,
    check: Option<Check<'d, budget::Elapsed>>,
) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Failure<E>>> {
    let mut response = Some(response);
    PollFn::new(move |context: &mut Context<'_, 'd>| {
        use std::task::Poll;

        let Some(response) = response.take() else {
            return Poll::Pending;
        };
        let now = context.driver().driver_ref().clock().now();
        if let Err(elapsed) = bound.check_at(now) {
            return Poll::Ready(Err(timeout::Phase::Decode.failure(elapsed)));
        }
        let token = context.region_token();
        let result = match check {
            Some(check) => decoder.decode(token, response, &[check]),
            None => decoder
                .decode::<0, Infallible>(token, response, &[])
                .map_err(|error| Checked::Work(error.into_work())),
        };
        Poll::Ready(result.map_err(|error| match error {
            Checked::Work(cause) => Failure::new(cause.generalize(), Safety::PossiblyCommitted),
            Checked::Check(elapsed) => timeout::Phase::Decode.failure(elapsed),
        }))
    })
}
