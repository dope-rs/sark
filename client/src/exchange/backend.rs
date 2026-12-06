use std::{convert, num::NonZero};

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock::Check;
use dope::core::driver::schedule::clock::timer;
use dope::core::driver::schedule::ready::wake::queue;
use dope::core::executor::task::{self, context, time::budget};
use dope::core::io::socket::option;
use dope::manifold::client::attempt::{self, queue::mailbox};
use dope::manifold::client::close;
use dope::manifold::network::wire;
use dope::manifold::network::wire::terminal;
use dope::net::tcp;
use o3::{
    buffer::{resident, segments, storage},
    depot::{arena::slab::Vacancy, queue::resident::Fixed},
};
use reply::decode::Decoder;

use crate::{
    Error, RequestError,
    channel::dynamic::{self, origin},
    config::report,
    conn::connect,
    exchange::{
        Handle, Stream, capacity, net,
        request::{self, Encoded, Headers, Request},
        response::phases,
    },
    reply,
};

pub(crate) enum Admit<S, D, R> {
    Stream(S),
    Dial(D, Encoded),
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
    type Connecting: task::Fiber<'d> + Unpin;

    fn decoder(self) -> &'app Decoder<'d>;

    fn requests(self) -> &'app Request;

    fn segments(
        self,
    ) -> &'app segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>;

    fn timer(self) -> timer::Timer<'d>;

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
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

    fn cancel_dial(self, dial: Self::Connecting);

    fn connect(
        self,
        outcome: <Self::Connecting as task::Fiber<'d>>::Output,
        encoded: Encoded,
        check: Check<'d, budget::Elapsed>,
        context: &mut context::Context<'_, 'd>,
    ) -> Result<Self::Stream, Error<Self::Cause, Self::Mailbox>>;
}

impl<'app, 'w: 'app, 'd: 'app, B: ?Sized, ID: Identity, W: wire::Spec + 'w, F: 'w> Backend<'app, 'd>
    for Handle<'app, 'd, B, crate::channel::Port<'w, 'd, ID, W, F>>
where
    F: report::raw::Policy<terminal::Error<'w, W>>,
{
    type Cause = F::Detail<'app>;
    type Mailbox = convert::Infallible;
    type Stream = Stream<'app, 'd, B, ID, terminal::Error<'w, W>, F>;
    type Route = ();
    type Lanes = Fixed<1>;
    type Connecting = convert::Infallible;

    fn decoder(self) -> &'app Decoder<'d> {
        &self.port.protocol.decode
    }

    fn requests(self) -> &'app Request {
        &self.port.protocol.requests
    }

    fn segments(
        self,
    ) -> &'app segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>> {
        self.port.protocol.response_segments.get()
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
        Ok(((), encoded))
    }

    fn admit(
        self,
        prepared: (Self::Route, Encoded),
        check: Check<'d, budget::Elapsed>,
        driver: &mut driver::Local<'d>,
    ) -> Admitted<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        let Some(claim) = net::Claim::try_acquire(&protocol.transport, driver, (), &protocol.io)?
        else {
            if protocol.transport.pool.len() == 0
                && let Some(cause) = self.port.exhausted.get()
            {
                return Err(Error::Connect(cause.into()));
            }
            return Ok(Admit::Wait(prepared));
        };
        let ((), encoded) = prepared;
        Stream::submit::<false, _, _, _>(&protocol.io, self.bound, claim, encoded, check)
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
            .register((), entry, context)
    }

    fn connect(
        self,
        outcome: <Self::Connecting as task::Fiber<'d>>::Output,
        _: Encoded,
        _: Check<'d, budget::Elapsed>,
        _: &mut context::Context<'_, 'd>,
    ) -> Result<Self::Stream, Error<Self::Cause, Self::Mailbox>> {
        match outcome {}
    }

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }

    fn cancel_dial(self, dial: Self::Connecting) {
        match dial {}
    }
}

impl<'app, 'd: 'app, B: ?Sized, ID: Identity> Backend<'app, 'd>
    for Handle<'app, 'd, B, dynamic::Port<'d, ID>>
{
    type Cause = convert::Infallible;
    type Mailbox = mailbox::Error<'d, ID>;
    type Stream = Stream<'app, 'd, B, ID>;
    type Route = origin::Key<'app, ID>;
    type Lanes = NonZero<usize>;
    type Connecting =
        mailbox::Lease<'app, 'd, tcp::Tcp, origin::Index<ID>, dynamic::Outcome<'d, ID>, ID>;

    fn decoder(self) -> &'app Decoder<'d> {
        &self.port.protocol.decode
    }

    fn requests(self) -> &'app Request {
        &self.port.protocol.requests
    }

    fn segments(
        self,
    ) -> &'app segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>> {
        self.port.protocol.response_segments.get()
    }

    fn timer(self) -> timer::Timer<'d> {
        self.port.protocol.timer
    }

    fn prepare(
        self,
        request: &request::Admitted<'_>,
        headers: Headers<'_>,
    ) -> PreparedFor<'app, 'd, Self> {
        let protocol = &self.port.protocol;
        protocol
            .transport
            .pool
            .origins
            .encode(&protocol.requests, request, headers)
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
            return Stream::submit::<false, _, _, _>(
                &protocol.io,
                self.bound,
                claim,
                encoded,
                check,
            )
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
        );
        Ok(Admit::Dial(dial, encoded))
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

    fn connect(
        self,
        outcome: <Self::Connecting as task::Fiber<'d>>::Output,
        encoded: Encoded,
        check: Check<'d, budget::Elapsed>,
        context: &mut context::Context<'_, 'd>,
    ) -> Result<Self::Stream, Error<Self::Cause, Self::Mailbox>> {
        let (outcome, attempt) = outcome;
        let conn = match outcome {
            dynamic::Outcome::Connected(conn) => conn,
            dynamic::Outcome::Failed(error) => {
                attempt.cancel();
                return Err(Error::Connect(error.into()));
            }
        };
        let protocol = &self.port.protocol;
        let result = match net::Claim::try_new(&protocol.transport, context.driver(), conn) {
            Ok(claim) => {
                Stream::submit::<true, _, _, _>(&protocol.io, self.bound, claim, encoded, check)
            }
            Err(error) => Err(error),
        };
        match result {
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
        }
    }

    fn cancel(self, entry: &mut queue::Registration<'app, 'd, Self::Lanes>) {
        self.port.protocol.transport.waiters.cancel(entry);
    }

    fn cancel_dial(self, dial: Self::Connecting) {
        if let mailbox::Cancellation::Settled(outcome) = dial.cancel() {
            self.port.reclaim(outcome);
        }
    }
}
