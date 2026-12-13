use std::{convert, marker::PhantomData, task};

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock::Check;
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::io::socket::option;
use dope::manifold::client::attempt::{self, queue::mailbox};
use dope::manifold::client::close;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope::net::tcp;
use dope_fiber::task::{context, time::budget};
use o3::base::cell::region;
use o3::depot::{self, arena::slab::Vacancy, queue::resident::Fixed};
use o3::mem;

use crate::{
    Error, RequestError,
    channel::{
        Exchange,
        dynamic::{self, origin},
    },
    config::report,
    conn::connect,
    exchange::{
        Delivery, Handle, Stream, capacity, net,
        request::{self, Encoded, Headers},
        response::phases,
    },
};

pub(crate) enum Admit<S, D, R> {
    Stream(S),
    Dial(D),
    Wait((R, Encoded)),
}

type PreparedFor<'app, 'd, B> = Result<
    (<B as Backend<'app, 'd>>::Route, Encoded),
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
    type Mailbox: 'app;
    type Stream: phases::Events<'d, Error = Self::Cause> + Unpin;
    type Route: Unpin + 'app;
    type Lanes: 'app;
    type Connecting: Unpin;

    fn exchange(self) -> &'app Exchange<'d>;

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> PreparedFor<'app, 'd, Self>;

    fn admit(
        self,
        prepared: (Self::Route, Encoded),
        check: Check<'d, budget::Elapsed>,
        driver: &mut driver::Local<'d>,
    ) -> Admitted<'app, 'd, Self>;

    fn try_register(
        self,
        route: &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: &context::Context<'_, 'd>,
    ) -> Result<(), capacity::Error>;

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>);

    fn poll_dial(
        self,
        dial: &mut Self::Connecting,
        check: Check<'d, budget::Elapsed>,
        context: &mut context::Context<'_, 'd>,
    ) -> task::Poll<Delivery<Self::Stream, Self::Cause, Self::Mailbox>>;

    fn cancel_dial(self, dial: &mut Self::Connecting);
}

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'app, P: 'd>
    Backend<'app, 'd> for Handle<'app, 'd, B, crate::channel::Port<'w, 'd, ID, W, F, P>>
where
    F: report::Policy<terminal::Error<'w, W>>,
{
    type Cause = F::Detail<'app>;
    type Mailbox = convert::Infallible;
    type Stream = Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F, P>;
    type Route = ();
    type Lanes = Fixed<1>;
    type Connecting = convert::Infallible;

    fn exchange(self) -> &'app Exchange<'d> {
        &self.port.protocol.exchange
    }

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> PreparedFor<'app, 'd, Self> {
        if !request.is_base() {
            return Err(Error::Request(RequestError::CrossOrigin));
        }
        let encoded = self
            .exchange()
            .requests
            .encode(request, headers)
            .map_err(Error::generalize)?;
        Ok(((), encoded))
    }

    fn admit(
        self,
        prepared: (Self::Route, Encoded),
        check: Check<'d, budget::Elapsed>,
        driver: &mut driver::Local<'d>,
    ) -> Admitted<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        let Some(claim) =
            net::Claim::try_acquire(&protocol.transport, driver, PhantomData, &protocol.io)?
        else {
            if protocol.transport.pool.len() == 0
                && let Some(cause) = self.port.exhausted.get()
            {
                return Err(Error::Connect(cause.into()));
            }
            return Ok(Admit::Wait(prepared));
        };
        let ((), encoded) = prepared;
        claim
            .submit(&protocol.io, self.bound, encoded, check)
            .map(Admit::Stream)
    }

    fn try_register(
        self,
        (): &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: &context::Context<'_, 'd>,
    ) -> Result<(), capacity::Error> {
        self.port
            .protocol
            .transport
            .waiters
            .register(PhantomData, entry, context)
    }

    fn poll_dial(
        self,
        dial: &mut Self::Connecting,
        _: Check<'d, budget::Elapsed>,
        _: &mut context::Context<'_, 'd>,
    ) -> task::Poll<Delivery<Self::Stream, Self::Cause, Self::Mailbox>> {
        match *dial {}
    }

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }

    fn cancel_dial(self, dial: &mut Self::Connecting) {
        match *dial {}
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity, P: 'd, N: 'd> Backend<'app, 'd>
    for Handle<'app, 'd, B, dynamic::Port<'d, ID, P, N>>
{
    type Cause = convert::Infallible;
    type Mailbox = mailbox::Error<'d, ID>;
    type Stream = Stream<'app, 'd, B, ID, convert::Infallible, report::Never, P>;
    type Route = origin::Key<'app, 'd, (P, N)>;
    type Lanes = depot::raw::Domain<'d, (P, N)>;
    type Connecting = mem::raw::Storage<(
        mailbox::Lease<
            'app,
            'd,
            tcp::Tcp,
            depot::raw::Published<'d, (P, N)>,
            dynamic::Outcome<'d, ID>,
            ID,
        >,
        Encoded,
    )>;

    fn exchange(self) -> &'app Exchange<'d> {
        &self.port.protocol.exchange
    }

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> PreparedFor<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        protocol
            .transport
            .pool
            .origins
            .encode(&protocol.exchange.requests, request, headers, token)
            .map_err(Error::widen)
    }

    fn admit(
        self,
        prepared: (Self::Route, Encoded),
        check: Check<'d, budget::Elapsed>,
        driver: &mut driver::Local<'d>,
    ) -> Admitted<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        let (origin, encoded) = prepared;
        if let Some(claim) =
            net::Claim::try_acquire(&protocol.transport, driver, origin.index(), &protocol.io)
                .map_err(Error::widen)?
        {
            return claim
                .submit(&protocol.io, self.bound, encoded, check)
                .map(Admit::Stream)
                .map_err(Error::widen);
        }
        let vacant = match self.port.pending.try_reserve() {
            Ok(vacant) => vacant,
            Err(mailbox::Error::Queue(Vacancy::Full)) => {
                return Ok(Admit::Wait((origin, encoded)));
            }
            Err(error) => {
                let error = connect::Error::Mailbox(error);
                return Err(Error::Connect(error));
            }
        };
        let dial = vacant.start(
            origin.index(),
            attempt::StreamTarget::new(&origin.address(), option::Set::EMPTY),
            None,
        );
        Ok(Admit::Dial(mem::raw::Storage::filled((dial, encoded), ())))
    }

    fn try_register(
        self,
        route: &Self::Route,
        entry: &mut queue::Registration<'app, 'd, Self::Lanes>,
        context: &context::Context<'_, 'd>,
    ) -> Result<(), capacity::Error> {
        self.port
            .protocol
            .transport
            .waiters
            .register(route.index(), entry, context)
    }

    fn poll_dial(
        self,
        dial: &mut Self::Connecting,
        check: Check<'d, budget::Elapsed>,
        context: &mut context::Context<'_, 'd>,
    ) -> task::Poll<Delivery<Self::Stream, Self::Cause, Self::Mailbox>> {
        let Some(mut active) = dial.occupied() else {
            return task::Poll::Pending;
        };
        let (outcome, attempt) = task::ready!(active.get_mut().0.poll(context.completion()));
        let ((lease, encoded), _) = active.take();
        drop(lease);
        let conn = match outcome {
            dynamic::Outcome::Connected(conn) => conn,
            dynamic::Outcome::Failed(error) => {
                attempt.cancel();
                return task::Poll::Ready(Err(Error::Connect(error.into())));
            }
        };
        let protocol = &self.port.protocol;
        let result = match net::Claim::try_new(&protocol.transport, context.driver(), conn) {
            Ok(claim) => claim.submit(&protocol.io, self.bound, encoded, check),
            Err(error) => Err(error),
        };
        task::Poll::Ready(match result {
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

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }

    fn cancel_dial(self, dial: &mut Self::Connecting) {
        if let Some(active) = dial.occupied() {
            let ((lease, _encoded), _) = active.take();
            if let mailbox::Cancellation::Settled(outcome) = lease.cancel() {
                self.port.reclaim(outcome);
            }
        }
    }
}
