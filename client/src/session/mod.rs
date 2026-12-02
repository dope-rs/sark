use std::{marker::PhantomData, mem};

use app::request;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::{Errno, driver};
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::attempt::queue::mailbox::Domain;
use dope::manifold::client::close::Request as _;
use dope::manifold::client::open as opening;
use dope::manifold::client::{app, attempt, close, conn, session};
use dope::manifold::network::connection::{egress, event};
use dope::manifold::network::wire::{self, Spec, failure, terminal};
use dope::manifold::service::bindings::failures::{end, start};
use dope::net::tcp::Tcp;
use driver::schedule::{self, clock};
use dynamic::{
    channel::{Failure, Outcome, Port},
    origin::Index,
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::pool,
};

use crate::{
    channel,
    config::report,
    dynamic,
    exchange::{Reuse, net},
};

mod kind;
#[doc(hidden)]
pub mod open;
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

impl<'s, 'w, 'd: 's + 'w, ID: Identity + 'd, P, O, W> app::Application<'w, 'd, W, ID>
    for Connector<'s, ID, P, O>
where
    P: Route<'s, 'd, ID>,
    W: wire::Spec + 'd,
{
    type ConnState = Reuse;
    type Continuation = app::resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = pool::Cursor;
    type Requests = request::Enabled;

    fn flush(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        close: &conn::Closing,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        self.root
            .input(id, input, close.status(), driver.region_token());
    }

    fn take_close(&self, id: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.root.protocol().io.take_close(id)
    }

    fn transmit_failed(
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
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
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
        _: &mut Self::ConnState,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        net::Pool::finish_close(self, proof, driver.region_token());
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.root
            .protocol()
            .transport
            .pool
            .begin_close(&mut regions.0, id);
    }

    fn clear_send(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        match self
            .root
            .protocol()
            .io
            .retire(id, work, driver.region_token())
        {
            std::ops::ControlFlow::Break(done) => done,
            std::ops::ControlFlow::Continue(mut drain) => {
                while let o3::mem::quota::Admission::Item(body) = drain.take() {
                    drop(body);
                }
                drain.finish()
            }
        }
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, ID>,
        reason: close::Reason,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.root
            .protocol()
            .transport
            .pool
            .retire(id, work, driver.region_token(), reason)
    }

    fn inbound(
        &self,
        id: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        self.root
            .protocol()
            .transport
            .pool
            .directory
            .idle_window(id.index().into_usize())
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }

    fn park(
        &mut self,
        work: schedule::app::Work<'_, 'd>,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let region = &mut regions.0;
        let net = &self.root.protocol().transport;
        if let Some(tag) = net.pool.maintain(work, region) {
            net.waiters.wake(tag);
        }
        if net.pool.responses.is_exhausted() {
            net.waiters.begin_drain();
        }
        net.waiters.drain(work);
        if net.pool.directory.len() != 0 && net.waiters.has_io() && work.permit().is_some() {
            net.waiters.wake_io();
        }
        if self.root.can_wake(region) && work.permit().is_some() {
            net.waiters.wake_next();
        }
    }

    fn shutdown(&mut self) {
        self.root.protocol().transport.waiters.begin_drain();
    }

    fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        let net = &self.root.protocol().transport;
        if net.pool.responses.is_exhausted() {
            net.waiters.begin_drain();
        }
        match net.pool.responses.work() {
            dope_fiber::reply::Work::Pending => std::ops::ControlFlow::Break(()),
            dope_fiber::reply::Work::Idle
                if net.waiters.has_drain()
                    || (net.pool.directory.len() != 0 && net.waiters.has_io())
                    || self.root.can_wake(region) =>
            {
                std::ops::ControlFlow::Break(())
            }
            dope_fiber::reply::Work::Idle => std::ops::ControlFlow::Continue(()),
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
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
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
        match protocol.transport.try_activate(&protocol.io, entry) {
            Ok(()) => app::Admission::Attached,
            Err(error) => self.root.reject(entry.completion(), error),
        }
    }

    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, ID, R>,
        _: &mut Self::ConnState,
        close: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (attempt, _, lifetime, _) = activation.into_parts();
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
    F: 'w + report::Policy<terminal::Error<'w, W>>,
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
    F: 'w + report::Policy<terminal::Error<'w, W>>,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: opening::Exhaustion,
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
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let cause = match cause {
            opening::Exhaustion::Identity => Failure::IdentityExhausted,
            opening::Exhaustion::Submission(error) => Failure::Attempt(
                attempt::ConnectFault::Transport(event::ConnectError::Admission(error)),
            ),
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
        cause: wire::open::Error<'w, W>,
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
