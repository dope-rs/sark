use std::{convert, ops::ControlFlow, pin, task::Poll};

use dope::core::driver::schedule::clock::Check;
use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock::timer;
use dope::core::driver::schedule::ready::wake::queue;
use dope::manifold::client::attempt::queue::mailbox;
use dope::manifold::client::close;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope_fiber::{abi, context, task::time::budget};
use o3::{
    buffer::{resident, segments},
    depot::queue::resident::Fixed,
};
use reply::decode::Decoder;
use crate::{Error, RequestError, capacity, reply};

use crate::{
    config::report,
    dynamic::{self, dial, origin},
    exchange::{
        dispatch::{Admit, Prepared},
        net,
        request::{self, Encoded, Headers, Request},
        response::phases,
    },
    request::Handle,
};

type PreparedFor<'app, 'd, B> = Result<
    Prepared<<B as Backend<'app, 'd>>::Route>,
    Error<<B as Backend<'app, 'd>>::Cause, <B as Backend<'app, 'd>>::Mailbox>,
>;
type Admitted<'app, 'd, B> = Result<
    Admit<
        <B as Backend<'app, 'd>>::Stream,
        <B as Backend<'app, 'd>>::Connecting,
        <B as Backend<'app, 'd>>::Route,
    >,
    Error<<B as Backend<'app, 'd>>::Cause, <B as Backend<'app, 'd>>::Mailbox>,
>;

pub(crate) trait Backend<'app, 'd>: Copy + Unpin {
    type Cause;
    type Mailbox: 'd;
    type Stream: phases::Events<'d, Error = Self::Cause> + Unpin;
    type Route: Unpin + 'app;
    type Lanes: 'app;
    type Connecting: Unpin;

    fn decoder(self) -> &'app Decoder<'d>;

    fn requests(self) -> &'app Request;

    fn segments(self) -> &'app segments::Pool<resident::Shared<'d>>;

    fn timer(self) -> timer::Timer<'d>;

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
    ) -> PreparedFor<'app, 'd, Self>;

    fn admit<'turn>(
        self,
        prepared: Prepared<Self::Route>,
        check: Check<'d, budget::Elapsed>,
        driver: driver::Context<'turn, 'd>,
    ) -> Admitted<'app, 'd, Self>;

    fn try_register(
        self,
        route: &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: pin::Pin<&context::Context<'_, 'd>>,
    ) -> Result<(), capacity::Error>;

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>);

    fn connect(
        self,
        connecting: Self::Connecting,
        check: Check<'d, budget::Elapsed>,
        admit: context::Admission<'_, '_, 'd>,
    ) -> ControlFlow<Result<Self::Stream, Error<Self::Cause, Self::Mailbox>>, Self::Connecting>;
}

impl<
    'app,
    'w: 'app,
    'd: 'app,
    B: ?Sized,
    ID: Identity,
    W: wire::Spec + 'w,
    F: 'w,
> Backend<'app, 'd> for Handle<'app, 'w, 'd, B, ID, W, F>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Cause = F::Detail<'app>;
    type Mailbox = convert::Infallible;
    type Stream = crate::Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F>;
    type Route = ();
    type Lanes = Fixed<1>;
    type Connecting = convert::Infallible;

    fn decoder(self) -> &'app Decoder<'d> {
        &self.port.protocol.decode
    }

    fn requests(self) -> &'app Request {
        &self.port.protocol.requests
    }

    fn segments(self) -> &'app segments::Pool<resident::Shared<'d>> {
        &self.port.protocol.response_segments
    }

    fn timer(self) -> timer::Timer<'d> {
        self.port.protocol.timer
    }

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
    ) -> PreparedFor<'app, 'd, Self> {
        if !request.is_base() {
            return Err(Error::Request(RequestError::CrossOrigin));
        }
        let encoded = self
            .port
            .protocol
            .requests
            .encode(request, headers)
            .map_err(Error::generalize)?;
        Ok(Prepared::new((), encoded))
    }

    fn admit<'turn>(
        self,
        prepared: Prepared<Self::Route>,
        check: Check<'d, budget::Elapsed>,
        driver: driver::Context<'turn, 'd>,
    ) -> Admitted<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        let Some(claim) = net::Claim::try_acquire(&protocol.transport, driver, (), &protocol.io)?
        else {
            if protocol.transport.pool.directory.len() == 0
                && let Some(cause) = self.port.exhausted.get()
            {
                return Err(Error::Connect(cause.into()));
            }
            return Ok(Admit::Wait(prepared));
        };
        let ((), encoded) = prepared.into_parts();
        crate::Stream::submit::<false, _, _, _>(
            &protocol.io,
            self.bound,
            claim,
            encoded,
            check,
        )
        .map(Admit::Stream)
    }

    fn try_register(
        self,
        (): &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: pin::Pin<&context::Context<'_, 'd>>,
    ) -> Result<(), capacity::Error> {
        self.port
            .protocol
            .transport
            .waiters
            .register((), entry, context)
    }

    fn connect(
        self,
        connecting: Self::Connecting,
        _: Check<'d, budget::Elapsed>,
        _: context::Admission<'_, '_, 'd>,
    ) -> ControlFlow<Result<Self::Stream, Error<Self::Cause, Self::Mailbox>>, Self::Connecting> {
        match connecting {}
    }

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity + 'd> Backend<'app, 'd>
    for dynamic::Handle<'app, 'd, B, ID>
{
    type Cause = convert::Infallible;
    type Mailbox = mailbox::Error<'d, ID>;
    type Stream = crate::Stream<'app, 'd, B, ID>;
    type Route = origin::Key<'app, ID>;
    type Lanes = std::num::NonZero<usize>;
    type Connecting = (abi::Task<dial::Dial<'app, 'd, ID>>, Encoded);

    fn decoder(self) -> &'app Decoder<'d> {
        &self.port.protocol.decode
    }

    fn requests(self) -> &'app Request {
        &self.port.protocol.requests
    }

    fn segments(self) -> &'app segments::Pool<resident::Shared<'d>> {
        &self.port.protocol.response_segments
    }

    fn timer(self) -> timer::Timer<'d> {
        self.port.protocol.timer
    }

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
    ) -> PreparedFor<'app, 'd, Self> {
        let (origin, encoded) = self.port.origins.encode(
            &self.port.protocol.requests, request, headers,
        )?;
        Ok(Prepared::new(origin, encoded))
    }

    fn admit<'turn>(
        self,
        prepared: Prepared<Self::Route>,
        check: Check<'d, budget::Elapsed>,
        driver: driver::Context<'turn, 'd>,
    ) -> Admitted<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        let (origin, encoded) = prepared.into_parts();
        if let Some(claim) =
            net::Claim::try_acquire(&protocol.transport, driver, origin.index(), &protocol.io)
                .map_err(Error::widen)?
        {
            return crate::Stream::submit::<false, _, _, _>(
                &protocol.io,
                self.bound,
                claim,
                encoded,
                check,
            )
            .map(Admit::Stream)
            .map_err(Error::widen);
        }
        match dial::Dial::try_start(self.port, origin).map_err(Error::Connect)? {
            dial::Start::Ready(dial) => Ok(Admit::Dial((abi::Task::new(dial), encoded))),
            dial::Start::Pending(origin) => Ok(Admit::Wait(Prepared::new(origin, encoded))),
        }
    }

    fn try_register(
        self,
        route: &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: pin::Pin<&context::Context<'_, 'd>>,
    ) -> Result<(), capacity::Error> {
        self.port
            .protocol
            .transport
            .waiters
            .register(route.index(), entry, context)
    }

    fn connect(
        self,
        (mut dial, encoded): Self::Connecting,
        check: Check<'d, budget::Elapsed>,
        admit: context::Admission<'_, '_, 'd>,
    ) -> ControlFlow<Result<Self::Stream, Error<Self::Cause, Self::Mailbox>>, Self::Connecting> {
        let (poll, mut context) = admit.poll(pin::Pin::new(&mut dial));
        match poll {
            Poll::Pending => ControlFlow::Continue((dial, encoded)),
            Poll::Ready(Err(error)) => ControlFlow::Break(Err(Error::Connect(error))),
            Poll::Ready(Ok((attempt, conn))) => {
                let protocol = &self.port.protocol;
                let result = match net::Claim::try_new(&protocol.transport, context.as_mut().driver(), conn) {
                    Ok(claim) => crate::Stream::submit::<true, _, _, _>(
                        &protocol.io,
                        self.bound,
                        claim,
                        encoded,
                        check,
                    ),
                    Err(error) => Err(error),
                };
                ControlFlow::Break(match result {
                    Ok(stream) => {
                        attempt.commit();
                        Ok(stream)
                    }
                    Err(error) => {
                        protocol.io.close(
                            conn,
                            close::Directive::reconnect(close::Reason::Local(
                                close::LocalOrigin::ResourceFailure,
                            )),
                        );
                        attempt.cancel();
                        Err(error.widen())
                    }
                })
            }
        }
    }

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }
}
