use std::{convert::Infallible, time};

use crate::{Failure, reply};
use dope::core::executor::task::{Fiber, time::sleep};
use dope::{
    core::driver::route::{Identity, KeyTag},
    manifold::client::attempt::queue::mailbox,
};
use sark_http::method::Method;

use crate::{Request, dynamic::channel, exchange::Call};

/// Copyable HTTP operations scoped to one installed on-demand connector.
pub type Handle<'app, 'd, B, ID = KeyTag<0>> = crate::Handle<'app, 'd, B, channel::Port<'d, ID>>;

impl<'app, 'd: 'app, B: ?Sized, ID: Identity> crate::Host<'app> for Handle<'app, 'd, B, ID> {
    fn host(&self) -> &'app str {
        let requests: &'app _ = &self.port.protocol.requests;
        requests.host()
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity + 'd> crate::Request<'app, 'd, ID>
    for Handle<'app, 'd, B, ID>
{
    type Error = Failure<Infallible, mailbox::Error<'d, ID>>;

    fn send_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<'d, Output = Result<reply::Scoped<'app, 'd>, Self::Error>> + 'r {
        Call::new(*self, method, path, headers, body).scoped::<true>()
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity> Handle<'app, 'd, B, ID> {
    pub fn sleep(&self, duration: time::Duration) -> Result<sleep::Sleep<'d>, sleep::Error> {
        sleep::Sleep::new(self.port.protocol.timer, duration)
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity + 'd> Handle<'app, 'd, B, ID> {
    pub fn get<'r>(
        &'r self,
        path: &'r str,
    ) -> impl Fiber<
        'd,
        Output = Result<reply::Scoped<'app, 'd>, Failure<Infallible, mailbox::Error<'d, ID>>>,
    > + 'r {
        self.send(Method::GET, path, &[])
    }

    pub fn send<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl Fiber<
        'd,
        Output = Result<reply::Scoped<'app, 'd>, Failure<Infallible, mailbox::Error<'d, ID>>>,
    > + 'r {
        self.send_with(method, path, &[], body)
    }

    pub fn stream<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        body: &'r [u8],
    ) -> impl Fiber<
        'd,
        Output = Result<
            crate::Stream<'app, 'd, B, ID>,
            Failure<Infallible, mailbox::Error<'d, ID>>,
        >,
    > + 'r {
        self.stream_with(method, path, &[], body)
    }

    pub fn stream_with<'r>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
    ) -> impl Fiber<
        'd,
        Output = Result<
            crate::Stream<'app, 'd, B, ID>,
            Failure<Infallible, mailbox::Error<'d, ID>>,
        >,
    > + 'r {
        Call::new(*self, method, path, headers, body).stream()
    }

    pub fn stream_get<'r>(
        &'r self,
        path: &'r str,
    ) -> impl Fiber<
        'd,
        Output = Result<
            crate::Stream<'app, 'd, B, ID>,
            Failure<Infallible, mailbox::Error<'d, ID>>,
        >,
    > + 'r {
        self.stream(Method::GET, path, &[])
    }
}
