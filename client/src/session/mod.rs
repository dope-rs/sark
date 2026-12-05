use dope::manifold::app::{Maintain, Park};
use dope::manifold::network::conn::egress::metadata::Queue;
use o3::mem::slot;
use std::{marker::PhantomData, mem, ops::ControlFlow};

use app::{
    request::{Enabled, Requests},
    resume,
};
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::{Errno, driver};
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::attempt::queue::mailbox::Domain;
use dope::manifold::client::close::Request as _;
use dope::manifold::client::conn::open::Exhaustion;
use dope::manifold::client::{app, attempt, close, conn, session};
use dope::manifold::network::conn::{egress, event};
use dope::manifold::network::wire::{self, Spec, failure, open::Error, terminal};
use dope::manifold::service::bindings::failures::{end, start};
use dope::net::tcp::Tcp;
use dope_fiber::reply;
use driver::schedule::{self, app::Work, clock, ready};
use dynamic::{
    channel::{Failure, Outcome, Port},
    origin::Index,
};
use o3::{base::cell::region, buffer::pool};

use crate::{
    channel,
    config::report,
    dynamic,
    exchange::{Reuse, net, net::pools},
    protocol::{
        self,
        codec::{
            output::Completion,
            state::{Framing, State},
        },
    },
};

mod kind;
#[doc(hidden)]
pub mod open;
mod parser;
pub(crate) mod route;

#[doc(hidden)]
pub use kind::Kind;
use route::Route;

/// HTTP protocol state paired with its original channel borrow by dope.
pub struct Connector<'s, ID: Identity, P, O = open::Never> {
    pub(crate) root: &'s P,
    open: O,
    route: crate::Covariant<ID>,
}

impl<'s, ID: Identity, P, O> Connector<'s, ID, P, O> {
    pub(crate) const fn bind(root: &'s P, open: O) -> Self {
        Self {
            root,
            open,
            route: PhantomData,
        }
    }
}

type Current<'s, 'd, ID, P> = Result<
    pools::Bound<'s, 'd, ID, <P as Kind<'d, ID>>::Tag, <P as Kind<'d, ID>>::Error, <P as Kind<'d, ID>>::Failure>,
    net::Open,
>;

impl<'s, 'd: 's, ID: Identity + 'd, P, O> Connector<'s, ID, P, O>
where
    P: Kind<'d, ID>,
    P::Tag: 's,
    P::State: 's,
{
    fn current(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        id: conn::Id<'d, ID>,
    ) -> Current<'s, 'd, ID, P>
    where
        P: Route<'s, 'd, ID>,
    {
        match current.take() {
            Some(current) => current,
            None => self
                .root
                .protocol()
                .transport
                .pool
                .try_current(id),
        }
    }

    fn fail_current(
        &self,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        state: &mut State<'d>,
        id: conn::Id<'d, ID>,
        close: &impl close::Request,
    ) -> Option<pools::Bound<'s, 'd, ID, P::Tag, P::Error, P::Failure>>
    where
        P: Route<'s, 'd, ID>,
    {
        let current = self.current(current, id);
        close.request(close::Directive::reconnect(close::Reason::Protocol));
        match current {
            Ok(current) => {
                state.framing = Framing::Head;
                Some(current)
            }
            Err(cause) => {
                close.request(cause.close());
                None
            }
        }
    }

    fn reject<'w, W>(
        &self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        current: &mut Option<Current<'s, 'd, ID, P>>,
        id: conn::Id<'d, ID>,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
        error: protocol::Error,
    ) where
        'd: 'w,
        W: wire::Spec + 'd,
        P: Route<'s, 'd, ID>,
    {
        let (_, state, _, _) = conn.parts();
        match self.fail_current(current, state, id, close) {
            Some(current) => {
                conn.direct();
                let (_, _, reuse, _) = conn.parts();
                net::publish(
                    self.root,
                    &current,
                    [Some(Err(error))],
                    Completion::Complete,
                    None,
                    reuse,
                    close,
                    driver,
                );
            }
            None => {
                drop(error);
                conn.direct();
            }
        }
    }
}

impl<'s, 'd: 's, ID: Identity + 'd, P: Route<'s, 'd, ID>, O> Maintain<'d>
    for &Connector<'s, ID, P, O>
{
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        let region = &mut regions.0;
        let net = &self.root.protocol().transport;
        if let Some(tag) = pools::Bound::maintain(&net.pool, work, region) {
            net.waiters.wake(tag);
        }
        if net.pool.responses().is_exhausted() {
            net.waiters.begin_drain();
        }
        net.waiters.drain(work);
        if net.pool.len() != 0 && net.waiters.has_io() && work.permit().is_some() {
            net.waiters.wake_io();
        }
        if self.root.can_wake(region) && work.permit().is_some() {
            net.waiters.wake_next();
        }
    }
}

impl<'s, 'd: 's, ID: Identity + 'd, P: Route<'s, 'd, ID>, O>
    app::Prepare<'d, Reuse, pool::Cursor, ID> for &Connector<'s, ID, P, O>
{
    fn prepare(self, out: app::Output<'_, 'd, Reuse, pool::Cursor, ID>) {
        self.root.input(
            out.id,
            out.input,
            out.close.status(),
            out.driver.region_token(),
        );
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, P, O, W> app::Application<'w, 'd, W, ID>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID>,
    W: wire::Spec + 'd,
{
    type ConnState = Reuse;
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = pool::Cursor;
    type Requests = Enabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(&*self)
    }

    fn take_close(&self, id: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.root.protocol().io.take_close(id)
    }

    fn send_failed(
        &self,
        id: conn::Id<'d, ID>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        self.root.protocol().transport.pool.failed(
            &mut regions.0,
            id,
            report::Failure::Transmit(failure),
        );
        None
    }

    fn io_fail(
        &mut self,
        error: Errno,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        self.root.protocol().transport.pool.failed(
            driver.region_token(),
            id,
            report::Failure::Receive(error),
        );
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        net::Pool::finish_close(self, proof, driver.region_token());
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, ID>,
        reason: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.root
            .protocol()
            .transport
            .pool
            .retire(id, work, driver.region_token(), reason)
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&*self)
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(&self.root.protocol().transport.waiters)
    }

    fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let net = &self.root.protocol().transport;
        if net.pool.responses().is_exhausted() {
            net.waiters.begin_drain();
        }
        match net.pool.responses().work() {
            reply::Work::Pending => ControlFlow::Break(()),
            reply::Work::Idle
                if net.waiters.has_drain()
                    || (net.pool.len() != 0 && net.waiters.has_io())
                    || self.root.can_wake(region) =>
            {
                ControlFlow::Break(())
            }
            reply::Work::Idle => ControlFlow::Continue(()),
        }
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, P, O, W> app::Requests<'w, 'd, W, ID>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID>,
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut Requests<'_, '_, 'd, Self::Send, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let _ = self.root.protocol().io.drain_ready(requests);
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, P, O, W, R> app::Connected<'w, 'd, W, ID, R>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID, Receipt = R>,
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, ID, R>) -> app::Admission {
        let protocol = self.root.protocol();
        match pools::Connection::try_activate(&protocol.transport.pool, &protocol.io, entry) {
            Ok(()) => app::Admission::Attached,
            Err(error) => self.root.reject(entry.completion(), error),
        }
    }

    fn connect(
        &mut self,
        entry: conn::Activation<'_, 'd, ID, R>,
        _: &mut Self::ConnState,
        close: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (attempt, _, lifetime, _) = entry.into_parts();
        match self
            .root
            .try_connect(attempt, lifetime.connection(), driver)
        {
            Ok(()) => {}
            Err(route::Connect::Open(error)) => close.request(error.close()),
            Err(route::Connect::Mailbox(_cause, _outcome)) => {
                close.request(close::Directive::reconnect(close::Reason::Local(
                    close::LocalOrigin::Superseded,
                )));
            }
        }
    }
}
impl<'s, 'w: 's, 'd: 's + 'w, ID, W, F, O> app::Failed<'w, 'd, W, ID>
    for Connector<'s, ID, channel::Port<'w, 'd, ID, W, F>, O>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    F: 'w + report::raw::Policy<terminal::Error<'w, W>>,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.protocol.transport.waiters.wake_io();
    }
}

impl<'s, 'w: 's, 'd: 's + 'w, ID, W, F, O> app::Exhausted<'w, 'd, W, ID>
    for Connector<'s, ID, channel::Port<'w, 'd, ID, W, F>, O>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    F: 'w + report::raw::Policy<terminal::Error<'w, W>>,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        if self.root.exhausted.get().is_none() {
            self.root.exhausted.set(Some(cause));
        }
        let waiters = &self.root.protocol.transport.waiters;
        waiters.begin_drain();
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, O, W>
    app::Failed<'w, 'd, W, ID, &'s Domain<'d, Tcp, Index<ID>, Outcome<'d, ID>, ID>>
    for Connector<'s, ID, Port<'d, ID>, O>
where
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        attempt: attempt::Completion<
            '_,
            'd,
            ID,
            &'s Domain<'d, Tcp, Index<ID>, Outcome<'d, ID>, ID>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.fail(&attempt, Failure::Attempt(cause));
    }
}

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, O, W>
    app::Exhausted<'w, 'd, W, ID, &'s Domain<'d, Tcp, Index<ID>, Outcome<'d, ID>, ID>>
    for Connector<'s, ID, Port<'d, ID>, O>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        attempt: attempt::Completion<
            '_,
            'd,
            ID,
            &'s Domain<'d, Tcp, Index<ID>, Outcome<'d, ID>, ID>,
        >,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let cause = match cause {
            Exhaustion::Identity => Failure::IdentityExhausted,
            Exhaustion::Submission(error) => Failure::Attempt(attempt::ConnectFault::Transport(
                event::ConnectError::Admission(error),
            )),
        };
        self.root.fail(&attempt, cause);
    }
}

impl<'s, 'w, 'd, W, ID: Identity, P, O, R> start::Sink<'w, 'd, W, ID, failure::Possible, R>
    for Connector<'s, ID, P, O>
where
    W: Spec<OpenFailure = failure::Possible> + failure::Errors<failure::Open> + 'w,
    O: start::Sink<'w, 'd, W, ID, failure::Possible, R>,
{
    fn fail(
        &self,
        key: attempt::Completion<'_, 'd, ID, R>,
        cause: Error<'w, W>,
        driver: &mut driver::Local<'d>,
    ) {
        start::Sink::fail(&self.open, key, cause, driver);
    }
}

impl<'s, 'w, 'd, W, ID: Identity, P, O> end::Sink<'w, 'd, W, ID, failure::Possible>
    for Connector<'s, ID, P, O>
where
    W: Spec<TerminalFailure = failure::Possible> + failure::Errors<failure::Terminal> + 'w,
    P: end::Sink<'w, 'd, W, ID, failure::Possible>,
{
    fn fail(
        &self,
        id: conn::Id<'d, ID>,
        cause: terminal::Error<'w, W>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        end::Sink::fail(self.root, id, cause, region);
    }
}

const _: () = assert!(
    mem::size_of::<Connector<'static, KeyTag<0>, channel::Port<'static, 'static>>>()
        == mem::size_of::<&()>()
);
