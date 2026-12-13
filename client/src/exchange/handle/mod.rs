use std::{num::NonZero, time::Duration};

use dope::core::client;

use dope::core::driver::schedule::{clock::timer::delay, ready::wake::queue};
use dope::core::driver::{route::Identity, schedule::clock::Check};
use dope::manifold::network::wire::{self, terminal};
use dope_fiber::reply::recv::attach;
use dope_fiber::task::{
    Fiber, PollFn,
    context::Context,
    time::{budget, clock, sleep::Sleep},
};
use sark_http::method::Method;

use crate::{
    Client, Error, Failure, Request, Safety, channel,
    config::report,
    exchange::capacity,
    exchange::timeout::Phase,
    exchange::{Dispatch, backend::Backend, response::phases},
    process, reply,
    session::Kind,
};

mod call;
use call::Call;

pub struct Handle<'app, 'd: 'app, B: ?Sized, P> {
    pub(crate) port: &'app P,
    pub(crate) bound: client::Bound<'app, 'd, B>,
}

impl<B: ?Sized, P> Copy for Handle<'_, '_, B, P> {}

impl<B: ?Sized, P> Clone for Handle<'_, '_, B, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 'd, B: ?Sized, P> Handle<'app, 'd, B, P> {
    pub fn get<'r, ID: Identity>(
        &'r self,
        path: &'r str,
    ) -> impl Fiber<
        'd,
        Output = Result<reply::Scoped<'app, 'd>, <Self as Request<'app, 'd, ID>>::Error>,
    > + 'r
    where
        Self: Request<'app, 'd, ID>,
    {
        self.send_with(Method::GET, path, &[], &[])
    }

    pub fn send<'r, ID: Identity>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl Fiber<
        'd,
        Output = Result<reply::Scoped<'app, 'd>, <Self as Request<'app, 'd, ID>>::Error>,
    > + 'r
    where
        Self: Request<'app, 'd, ID>,
    {
        self.send_with(method, path, &[], body)
    }
}

impl<'app, 'd, B: ?Sized, P> crate::Host<'app> for Handle<'app, 'd, B, P>
where
    Self: Backend<'app, 'd>,
{
    fn host(&self) -> &'app str {
        (*self).exchange().requests.host()
    }
}

impl<'app, 'd, B: ?Sized, P, ID: Identity, C, M> Request<'app, 'd, ID> for Handle<'app, 'd, B, P>
where
    P: Kind<'d, ID>,
    Self: Backend<'app, 'd, Cause = C, Mailbox = M>,
{
    type Error = Failure<C, M>;

    fn send_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r {
        Call::new(*self, method, path, headers, body).collected::<true, false, _, _>((), ())
    }
}

impl<'app, 'd, B: ?Sized, P, ID: Identity, S> Client<'app, 'd, ID> for Handle<'app, 'd, B, P>
where
    P: Kind<'d, ID>,
    Self: Backend<'app, 'd, Stream = S>,
    S: phases::Events<'d> + 'app,
{
    type Stream = S;

    fn sleep(&self, duration: Duration) -> Result<Sleep<'d>, delay::Error> {
        Sleep::new((*self).exchange().timer, duration)
    }

    fn stream_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<S, Self::Error>> + 'r {
        let call = Call::new(*self, method, path, headers, body);
        dope_fiber::fiber!('d => async move {
            let (backend, mut budget, headers, request) =
                call.prepare(clock::Clock::now().await, 0)?;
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
                            return Err(backoff.finish(Phase::Backoff.failure(elapsed)));
                        }
                        retries = backoff.start();
                    }
                }
            }
        })
    }
}

impl<'app, 'w: 'app, 'd, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'app, P: 'd>
    crate::Once<'app, 'd, ID> for Handle<'app, 'd, B, channel::Port<'w, 'd, ID, W, F, P>>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    fn send_once<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r {
        Call::new(*self, method, path, headers, body).collected::<false, false, _, _>((), ())
    }
}

impl<'app, 'w: 'app, 'd, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'app, P: 'd>
    crate::Ready<'d> for Handle<'app, 'd, B, channel::Port<'w, 'd, ID, W, F, P>>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Error = Error;

    fn connections(&self) -> usize {
        self.port.protocol.transport.pool.len()
    }

    fn wait_active<'r>(&'r self) -> impl Fiber<'d, Output = Result<(), Self::Error>> + 'r {
        use std::task::Poll;

        let net = &self.port.protocol.transport;
        let mut entry = queue::Registration::new();
        PollFn::new(move |cx: &mut Context<'_, 'd>| {
            if net.pool.responses().is_exhausted() {
                entry.clear();
                net.waiters.begin_drain();
                return Poll::Ready(Err(Error::Reply(attach::Error::IdentityExhausted)));
            }
            if net.pool.len() != 0 {
                entry.clear();
                return Poll::Ready(Ok(()));
            }
            if let Some(cause) = self.port.exhausted.get() {
                entry.clear();
                return Poll::Ready(Err(Error::Connect(cause.into())));
            }
            match net.waiters.register_io(&mut entry, cx) {
                Ok(()) => Poll::Pending,
                Err(cause) => {
                    entry.clear();
                    Poll::Ready(Err(Error::Capacity(capacity::Error::Waiter(cause.into()))))
                }
            }
        })
    }
}

impl<'app, 'd, B: ?Sized, P, ID: Identity, C, M> process::Process<'app, 'd, ID>
    for Handle<'app, 'd, B, P>
where
    Self: Backend<'app, 'd, Cause = C, Mailbox = M> + Request<'app, 'd, ID, Error = Failure<C, M>>,
{
    fn observed<'r, T, E, F, O>(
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
        Call::new(*self, method, path, headers, body).collected::<true, true, _, _>(
            observe,
            move |response, bound: Check<'d, budget::Elapsed>, attempt| {
                match process(response, bound, attempt) {
                    Ok(value) => bound.check().map(|()| Ok(value)),
                    Err(process::Error::Work(error)) => Ok(Err(error)),
                    Err(process::Error::Elapsed(elapsed)) => Err(elapsed),
                }
                .map_err(|elapsed| Phase::Decode.failure(elapsed).attempted(attempt))
            },
        )
    }
}
