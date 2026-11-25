use std::{convert::Infallible, pin};

use dope::core::driver::schedule::clock::Check;
use dope_fiber::{abi, context, task::time::budget};
use reply::decode::Decoder;
use crate::{Error, Failure, Safety, reply, timeout};
use sark_http::payload::compress::inflate::Checked;

pub(crate) fn scoped<'app, 'd, E>(
    decoder: &'app Decoder<'d>,
    response: reply::Scoped<'app, 'd>,
    check: Option<Check<'d, budget::Elapsed>>,
) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Failure<E>>> {
    let mut response = Some(response);
    abi::poll_fn(
        move |mut context: pin::Pin<&mut context::Context<'_, 'd>>| {
            use std::task::Poll;

            let Some(response) = response.take() else {
                return Poll::Pending;
            };
            let token = context.as_mut().region_token();
            let result = match check {
                Some(check) => decoder.decode(token, response, &[check]),
                None => decoder
                    .decode::<0, Infallible>(token, response, &[])
                    .map_err(|error| Checked::Work(error.into_work())),
            };
            Poll::Ready(result.map_err(|error| match error {
                Checked::Work(cause) => Failure::new(cause.generalize(), Safety::PossiblyCommitted),
                Checked::Check(elapsed) => expired(elapsed),
            }))
        },
    )
}

pub(crate) fn expired<E>(elapsed: budget::Elapsed) -> Failure<E> {
    Failure::new(
        Error::Timeout(timeout::Phase::Decode.expire(elapsed)),
        Safety::PossiblyCommitted,
    )
}
