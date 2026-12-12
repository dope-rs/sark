use std::{num::NonZero, result, time::Duration};

use crate::{Error, Failure, Safety, exchange::timeout::Phase, reply};
use dope::core::driver::schedule::clock::{Check, Moment};
use dope::core::executor::task::{
    Fiber,
    time::{budget, clock},
};
use sark_http::method::Method;

use crate::exchange::{
    Dispatch,
    backend::Backend,
    request::{Admitted, Headers},
    response::{decode, phases},
};

type Result<T, E, M> = result::Result<T, Failure<E, M>>;

pub(super) struct Call<'call, B> {
    backend: B,
    method: Method,
    path: &'call str,
    headers: &'call [(&'call str, &'call str)],
    body: &'call [u8],
}

impl<'call, B> Call<'call, B> {
    pub(super) const fn new(
        backend: B,
        method: Method,
        path: &'call str,
        headers: &'call [(&'call str, &'call str)],
        body: &'call [u8],
    ) -> Self {
        Self {
            backend,
            method,
            path,
            headers,
            body,
        }
    }

    pub(super) fn prepare<'app: 'call, 'd: 'app>(
        self,
        now: Moment<'d>,
        follows: u32,
    ) -> Result<(B, budget::Budget<'d>, Headers<'call>, Admitted<'call>), B::Cause, B::Mailbox>
    where
        B: Backend<'app, 'd>,
    {
        let Self {
            backend,
            method,
            path,
            headers,
            body,
        } = self;
        let exchange = backend.exchange();
        let budget = budget::Budget::try_new(exchange.timer, now, exchange.requests.timeout())
            .map_err(Error::Timer)
            .map_err(|cause| Failure::new(cause, Safety::BeforeSubmit))?;
        let headers = Headers::try_new(headers)
            .map_err(|cause| Failure::new(Error::Request(cause), Safety::BeforeSubmit))?;
        let request = Admitted::try_new(follows, exchange.requests.origin(), path, method, body)
            .map_err(|cause| Failure::new(cause.generalize(), Safety::BeforeSubmit))?;
        Ok((backend, budget, headers, request))
    }

    pub(super) fn collected<'app: 'call, 'd: 'app, const FOLLOW: bool, const PROCESS: bool, O, F>(
        self,
        mut observe: O,
        finish: F,
    ) -> impl Fiber<'d, Output = Result<F::Value, B::Cause, B::Mailbox>> + 'call
    where
        B: Backend<'app, 'd> + 'call,
        O: 'call,
        F: Finish<'app, 'd, B::Cause, B::Mailbox, O, PROCESS> + 'call,
    {
        dope_fiber::fiber!('d => async move {
            let follows = if FOLLOW { self.backend.exchange().requests.redirects() } else { 0 };
            let (backend, mut budget, headers, mut request) =
                self.prepare(clock::Clock::now().await, follows)?;
            loop {
                let response;
                let attempt;
                {
                    let mut retries = backend.exchange().requests.retries(&request);
                    loop {
                        let dispatched = {
                            let limit = backend.exchange().requests.dispatch();
                            let now = clock::Clock::now().await;
                            let mut scope = budget.scope(now, limit);
                            Dispatch::timed(backend, &request, headers, &mut scope).await
                        };
                        let result = match dispatched {
                            Ok(result) => result,
                            Err(elapsed) => return Err(retries.finish(Phase::Dispatch.failure(elapsed))),
                        };
                        let failure = match result {
                            Err(rejected) => Failure::new(rejected, Safety::BeforeSubmit),
                            Ok(stream) => {
                                let collected =
                                    phases::Head::new(stream, &backend.exchange().segments);
                                match budget.timeout_for(backend.exchange().requests.head_timeout(), collected).await {
                                    Ok(Ok((stream, assembly))) => {
                                        match budget.timeout(phases::Body::new(stream, assembly)).await {
                                            Ok(Ok(received)) => {
                                                response = received;
                                                attempt = retries.attempt();
                                                break;
                                            }
                                            Ok(Err(failure)) => failure.widen(),
                                            Err(elapsed) => {
                                                return Err(retries.finish(Phase::Body.failure(elapsed)));
                                            }
                                        }
                                    }
                                    Ok(Err(failure)) => failure.widen(),
                                    Err(elapsed) => Phase::Head.failure(elapsed),
                                }
                            }
                        };
                        let failure = retries.finish(failure);
                        let backoff = match retries.retry_after(&failure) {
                            Ok(backoff) => backoff,
                            Err(_) => return Err(failure),
                        };
                        F::retire(&mut observe, failure);
                        if let Err(elapsed) = budget.sleep(backoff.delay()).await {
                            return Err(backoff.finish(Phase::Backoff.failure(elapsed)));
                        }
                        retries = backoff.start();
                    }
                }
                if FOLLOW
                    && let Some(next) = request
                        .response(response.status(), response.headers.as_bytes())
                        .map_err(|failure| failure.attempted(attempt).generalize())?
                {
                    request = next;
                    continue;
                }
                let duration = backend.exchange().requests.decode();
                let scope = budget.scope(clock::Clock::now().await, duration);
                let bound = scope.checkpoint();
                let check = if PROCESS || duration != Duration::MAX { Some(bound) } else { None };
                let response = decode::scoped::<B::Cause>(&backend.exchange().decode, response, bound, check)
                .await
                .map_err(|failure| failure.attempted(attempt).widen())?;
                if check.is_none() {
                    bound.check()
                        .map_err(|elapsed| Phase::Decode.failure(elapsed).attempted(attempt))?;
                }
                return finish.response(response, bound, attempt);
            }
        })
    }
}

pub(super) trait Finish<'app, 'd: 'app, C, M, O, const PROCESS: bool> {
    type Value;

    fn retire(observe: &mut O, failure: Failure<C, M>);

    fn response(
        self,
        response: reply::Scoped<'app, 'd>,
        check: Check<'d, budget::Elapsed>,
        attempt: NonZero<u8>,
    ) -> Result<Self::Value, C, M>;
}

impl<'app, 'd: 'app, C, M> Finish<'app, 'd, C, M, (), false> for () {
    type Value = reply::Scoped<'app, 'd>;

    fn retire(_: &mut (), failure: Failure<C, M>) {
        drop(failure);
    }

    fn response(
        self,
        response: Self::Value,
        _: Check<'d, budget::Elapsed>,
        _: NonZero<u8>,
    ) -> Result<Self::Value, C, M> {
        Ok(response)
    }
}

impl<'app, 'd: 'app, C, M, O, F, T> Finish<'app, 'd, C, M, O, true> for F
where
    O: FnMut(&Failure<C, M>),
    F: FnOnce(reply::Scoped<'app, 'd>, Check<'d, budget::Elapsed>, NonZero<u8>) -> Result<T, C, M>,
{
    type Value = T;

    fn retire(observe: &mut O, failure: Failure<C, M>) {
        observe(&failure);
    }

    fn response(
        self,
        response: reply::Scoped<'app, 'd>,
        bound: Check<'d, budget::Elapsed>,
        attempt: NonZero<u8>,
    ) -> Result<Self::Value, C, M> {
        self(response, bound, attempt)
    }
}
