use std::time;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake::queue;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope_fiber::{abi, reply::recv::attach, task::time::sleep};
use crate::{Error, Failure, capacity, reply};
use sark_http::method::Method;

use crate::{Request, Stream, channel, config::report, exchange::Call};

/// Copyable HTTP operations scoped to the installed connector application.
pub type Handle<
    'app,
    'w,
    'd,
    B,
    ID = KeyTag<0>,
    W = wire::Identity,
    F = report::Never,
> = super::Handle<'app, 'd, B, channel::Port<'w, 'd, ID, W, F>>;

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'w>
    crate::Host<'app> for Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    fn host(&self) -> &'app str {
        let requests: &'app _ = &self.port.protocol.requests;
        requests.host()
    }
}

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'w>
    crate::Once<'app, 'd, ID> for Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    fn send_once<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r {
        Call::new(*self, method, path, headers, body).scoped::<false>()
    }
}

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'w>
    crate::Ready<'d> for Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Error = Error;

    fn connections(&self) -> usize {
        self.port.protocol.transport.pool.directory.len()
    }

    fn wait_active<'r>(&'r self) -> impl abi::Fiber<'d, Output = Result<(), Self::Error>> + 'r {
        use std::{pin, task::Poll};

        use dope_fiber::context;

        let net = &self.port.protocol.transport;
        let mut entry = queue::Registration::new();
        abi::poll_fn(move |cx: pin::Pin<&mut context::Context<'_, 'd>>| {
            if net.pool.responses.is_exhausted() {
                entry.clear();
                net.waiters.begin_drain();
                return Poll::Ready(Err(Error::Reply(attach::Error::IdentityExhausted)));
            }
            if net.pool.directory.len() != 0 {
                entry.clear();
                return Poll::Ready(Ok(()));
            }
            if let Some(cause) = self.port.exhausted.get() {
                entry.clear();
                return Poll::Ready(Err(Error::Connect(cause.into())));
            }
            match net.waiters.register_io(&mut entry, cx.as_ref()) {
                Ok(()) => Poll::Pending,
                Err(cause) => {
                    entry.clear();
                    Poll::Ready(Err(Error::Capacity(capacity::Error::Waiter(cause.into()))))
                }
            }
        })
    }
}

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'w>
    crate::Request<'app, 'd, ID> for Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Error = Failure<F::Detail<'app>>;

    fn send_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r {
        Call::new(*self, method, path, headers, body).scoped::<true>()
    }
}

impl<
    'app,
    'w: 'app,
    'd: 'app,
    B: ?Sized,
    ID: Identity,
    W: wire::Spec + 'w,
    F: 'w,
> Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    pub fn sleep(&self, duration: time::Duration) -> Result<sleep::Sleep<'d>, sleep::Error> {
        sleep::Sleep::new(self.port.protocol.timer, duration)
    }

    pub fn get<'r>(
        &'r self,
        path: &'r str,
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Failure<F::Detail<'app>>>> + 'r
    {
        self.send(Method::GET, path, &[])
    }

    pub fn send<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Failure<F::Detail<'app>>>> + 'r
    {
        self.send_with(method, path, &[], body)
    }

    pub fn retain<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Retained, Failure<F::Detail<'app>>>> + 'r {
        Call::new(*self, method, path, &[], body).retained()
    }

    pub fn collect<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Contiguous, Failure<F::Detail<'app>>>> + 'r {
        self.collect_with(method, path, &[], body)
    }

    pub fn collect_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl abi::Fiber<'d, Output = Result<reply::Contiguous, Failure<F::Detail<'app>>>> + 'r {
        Call::new(*self, method, path, headers, body).contiguous()
    }

    pub fn stream<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl abi::Fiber<
        'd,
        Output = Result<Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F>, Failure<F::Detail<'app>>>,
    > + 'r {
        self.stream_with(method, path, &[], body)
    }

    pub fn stream_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl abi::Fiber<
        'd,
        Output = Result<Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F>, Failure<F::Detail<'app>>>,
    > + 'r {
        Call::new(*self, method, path, headers, body).stream()
    }

    /// Returns a transfer-decoded GET event stream.
    /// It does not collect, redirect, or content-decode.
    pub fn stream_get<'r>(
        &'r self,
        path: &'r str,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F>, Failure<F::Detail<'app>>>,
    > + 'r {
        self.stream(Method::GET, path, &[])
    }
}
