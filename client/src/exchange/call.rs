use std::{num::NonZero, time::Duration};

use crate::{Error, Failure, Handle, Request, Safety, protocol, reply, timeout};
use dope::core::driver::{
    route::Identity,
    schedule::clock::{Check, Moment},
};
use dope::core::executor::task::{
    Fiber,
    time::{budget, clock},
};
use sark_http::method::Method;

use crate::{
    exchange::{
        dispatch::{Backend, Dispatch},
        request::{Admitted, Headers},
        response::{decode, phases},
    },
    process,
};

pub(crate) struct Call<'call, B> {
    backend: B,
    method: Method,
    path: &'call str,
    headers: &'call [(&'call str, &'call str)],
    body: &'call [u8],
}

impl<'call, B> Call<'call, B> {
    pub(crate) const fn new(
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

    fn prepare<'app, 'd>(
        self,
        now: Moment<'d>,
        follows: u32,
    ) -> super::Result<(B, budget::Budget<'d>, Headers<'call>, Admitted<'call>), B::Cause, B::Mailbox>
    where
        'd: 'app + 'call,
        'app: 'call,
        B: Backend<'app, 'd>,
    {
        let Self {
            backend,
            method,
            path,
            headers,
            body,
        } = self;
        let budget = budget::Budget::try_new(backend.timer(), now, backend.requests().timeout())
            .map_err(Error::Timer)
            .map_err(|cause| Failure::new(cause, Safety::BeforeSubmit))?;
        let headers = backend
            .requests()
            .admit(headers)
            .map_err(|cause| Failure::new(cause.generalize().widen(), Safety::BeforeSubmit))?;
        let request =
            Admitted::try_new(follows, backend.requests().origin(), path, method, body)
                .map_err(|cause| Failure::new(cause.generalize().widen(), Safety::BeforeSubmit))?;
        Ok((backend, budget, headers, request))
    }

    pub(crate) fn scoped<'app, 'd, const FOLLOW: bool>(
        self,
    ) -> impl Fiber<'d, Output = super::Result<reply::Scoped<'app, 'd>, B::Cause, B::Mailbox>> + 'call
    where
        'd: 'app + 'call,
        'app: 'call,
        B: Backend<'app, 'd> + 'call,
    {
        self.collected::<FOLLOW, false, _, _, _>(|_| {}, |response, _, _| Ok(response))
    }

    fn collected<'app, 'd, const FOLLOW: bool, const PROCESS: bool, T, F, O>(
        self,
        mut observe: O,
        complete: F,
    ) -> impl Fiber<'d, Output = super::Result<T, B::Cause, B::Mailbox>> + 'call
    where
        'd: 'app + 'call,
        'app: 'call,
        B: Backend<'app, 'd> + 'call,
        O: FnMut(&Failure<B::Cause, B::Mailbox>) + 'call,
        F: FnOnce(
                reply::Scoped<'app, 'd>,
                Check<'d, budget::Elapsed>,
                NonZero<u8>,
            ) -> super::Result<T, B::Cause, B::Mailbox>
            + 'call,
        T: 'call,
    {
        dope_fiber::fiber!('d => async move {
            let follows = if FOLLOW { self.backend.requests().redirects() } else { 0 };
            let (backend, mut budget, headers, mut request) =
                self.prepare(clock::Clock::now().await, follows)?;
            loop {
                let response;
                let attempt;
                {
                    let mut retries;
                    let mut scope;
                    {
                        let now = clock::Clock::now().await;
                        retries = protocol::retry::State::new(
                            backend.requests().retry(),
                            request.method(),
                        )
                        .with_prior(request.safety());
                        let limit = backend.requests().dispatch();
                        scope = budget.scope(now, limit);
                    }
                    loop {
                        let dispatched = {
                            let check = scope.checkpoint();
                            scope
                                .timeout(Dispatch::new(backend, &request, headers, check))
                                .await
                        };
                        drop(scope);
                        let result = match dispatched {
                            Ok(dispatched) => dispatched,
                            Err(elapsed) => {
                                return Err(retries.finish(Failure::new(
                                    Error::Timeout(timeout::Phase::Dispatch.expire(elapsed)),
                                    Safety::BeforeSubmit,
                                )));
                            }
                        };
                        let failure = match result {
                            Err(rejected) => Failure::new(rejected, Safety::BeforeSubmit),
                            Ok(stream) => {
                                let collected =
                                    phases::Head::new(stream, backend.segments());
                                match budget.timeout_for(backend.requests().head_timeout(), collected).await {
                                    Ok(Ok((stream, assembly))) => {
                                        match budget.timeout(phases::Body::new(stream, assembly)).await {
                                            Ok(Ok(received)) => {
                                                response = received;
                                                attempt = retries.attempt();
                                                break;
                                            }
                                            Ok(Err(failure)) => failure.widen(),
                                            Err(elapsed) => {
                                                return Err(retries.finish(Failure::new(
                                                    Error::Timeout(timeout::Phase::Body.expire(elapsed)),
                                                    Safety::PossiblyCommitted,
                                                )));
                                            }
                                        }
                                    }
                                    Ok(Err(failure)) => failure.widen(),
                                    Err(elapsed) => Failure::new(
                                        Error::Timeout(timeout::Phase::Head.expire(elapsed)),
                                        Safety::PossiblyCommitted,
                                    ),
                                }
                            }
                        };
                        let failure = retries.finish(failure);
                        let backoff = match retries.retry_after(&failure) {
                            Ok(backoff) => backoff,
                            Err(_) => return Err(failure),
                        };
                        observe(&failure);
                        drop(failure);
                        if let Err(elapsed) = budget.sleep(backoff.delay()).await {
                            return Err(backoff.finish(Failure::new(
                                Error::Timeout(timeout::Phase::Backoff.expire(elapsed)),
                                Safety::BeforeSubmit,
                            )));
                        }
                        retries = backoff.start();
                        scope = {
                            let limit = backend.requests().dispatch();
                            budget.scope(clock::Clock::now().await, limit)
                        };
                    }
                }
                if FOLLOW
                    && let Some(next) = request
                        .response(response.status(), response.headers.as_bytes())
                        .map_err(|failure| failure.attempted(attempt).generalize().widen())?
                {
                    request = next;
                    continue;
                }
                let duration = backend.requests().decode();
                let mut scope = budget.scope(clock::Clock::now().await, duration);
                let bound = scope.checkpoint();
                let check = if PROCESS || duration != Duration::MAX { Some(bound) } else { None };
                let decode = decode::scoped::<B::Cause>(backend.decoder(), response, check);
                let response = match scope.timeout(decode).await {
                    Ok(response) => response,
                    Err(elapsed) => Err(decode::expired(elapsed)),
                }
                .map_err(|failure| failure.attempted(attempt).widen())?;
                if check.is_none() {
                    bound.check()
                        .map_err(|elapsed| decode::expired(elapsed).attempted(attempt).widen())?;
                }
                return complete(response, bound, attempt);
            }
        })
    }

    pub(crate) fn stream<'app, 'd>(
        self,
    ) -> impl Fiber<'d, Output = super::Result<B::Stream, B::Cause, B::Mailbox>> + 'call
    where
        'd: 'app + 'call,
        'app: 'call,
        B: Backend<'app, 'd> + 'call,
    {
        dope_fiber::fiber!('d => async move {
            let (backend, mut budget, headers, request) =
                self.prepare(clock::Clock::now().await, 0)?;
            let mut retries = protocol::retry::State::new(
                backend.requests().retry(),
                request.method(),
            )
            .with_prior(request.safety());
            let mut scope = {
                let limit = backend.requests().dispatch();
                budget.scope(clock::Clock::now().await, limit)
            };
            loop {
                let dispatched = {
                    let check = scope.checkpoint();
                    scope
                        .timeout(Dispatch::new(backend, &request, headers, check))
                        .await
                };
                drop(scope);
                let result = match dispatched {
                    Ok(dispatched) => dispatched,
                    Err(elapsed) => {
                        return Err(retries.finish(Failure::new(
                            Error::Timeout(timeout::Phase::Dispatch.expire(elapsed)),
                            Safety::BeforeSubmit,
                        )));
                    }
                };
                match result {
                    Ok(mut stream) => {
                        phases::Events::attempted(&mut stream, retries.attempt());
                        return Ok(stream);
                    }
                    Err(rejected) => {
                        let failure =
                            Failure::new(rejected, Safety::BeforeSubmit);
                        let backoff = match retries.retry_after(&failure) {
                            Ok(backoff) => backoff,
                            Err(retries) => return Err(retries.finish(failure)),
                        };
                        drop(failure);
                        if let Err(elapsed) = budget.sleep(backoff.delay()).await {
                            return Err(backoff.finish(Failure::new(
                                Error::Timeout(timeout::Phase::Backoff.expire(elapsed)),
                                Safety::BeforeSubmit,
                            )));
                        }
                        retries = backoff.start();
                        scope = {
                            let limit = backend.requests().dispatch();
                            budget.scope(clock::Clock::now().await, limit)
                        };
                    }
                }
            }
        })
    }
}

impl<'app, 'd: 'app, B: ?Sized, P, ID: Identity, C, M> process::Process<'app, 'd, ID>
    for Handle<'app, 'd, B, P>
where
    Self: Backend<'app, 'd, Cause = C, Mailbox = M> + Request<'app, 'd, ID, Error = Failure<C, M>>,
{
    fn process_observed<'r, T, E, F, O>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
        observe: O,
        process: F,
    ) -> impl Fiber<'d, Output = Result<Result<T, E>, Self::Error>> + 'r
    where
        O: FnMut(&Self::Error) + 'r,
        F: FnOnce(
                reply::Scoped<'app, 'd>,
                Check<'d, budget::Elapsed>,
                NonZero<u8>,
            ) -> Result<T, process::Error<E>>
            + 'r,
        T: 'r,
        E: 'r,
    {
        Call::new(*self, method, path, headers, body).collected::<true, true, _, _, _>(
            observe,
            move |response, bound, attempt| {
                match process(response, bound, attempt) {
                    Ok(value) => bound.check().map(|()| Ok(value)),
                    Err(process::Error::Work(error)) => Ok(Err(error)),
                    Err(process::Error::Elapsed(elapsed)) => Err(elapsed),
                }
                .map_err(|elapsed| decode::expired(elapsed).attempted(attempt).widen())
            },
        )
    }
}
