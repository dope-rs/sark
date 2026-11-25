use std::{marker::PhantomData, mem};

use app::{
    admit::Registered,
    request::{self, Turn},
};
use dope::manifold::client::session::codec::mode;
use dope::core::{Errno, driver};
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::io::socket;
use dope::manifold::app::Park;
use dope::manifold::network::connection::{egress, event};
use dope::manifold::client::{app, attempt, close, conn, session};
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::session::{Connection, policy, response, turns};
use dope::manifold::client::session::app::admit;
use dope::manifold::client::session::app::drain::Ready;
use dope::manifold::client::session::app::request::Source;
use dope::manifold::client::open as opening;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{Spec, terminal};
use driver::schedule::{self, clock};
use dynamic::channel::{Failure, Port};
use o3::{
    base::{cell::region, time::Positive},
    buffer::pool,
};
use policy::{end, start};
use crate::protocol::codec::Codec;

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

impl<'s, 'd, ID: Identity, P, O> session::Session<'d, ID> for Connector<'s, ID, P, O>
where
    P: Kind<'d, ID>,
{
    type Codec = Codec;
    type Connect = Full;
    type ConnState = Reuse;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = pool::Cursor;

    fn codec(&self) -> &Self::Codec {
        self.root.codec()
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    session::Commit<'d, net::Output<'s, 'd, ID, P>, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
{
    fn commit(
        &mut self,
        prepared: response::Committed<net::Output<'s, 'd, ID, P>>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let mut parts = ctx.parts();
        if let Some(close) = net::Output::publish(prepared, &mut parts.driver, parts.state) {
            parts.request(close);
        }
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    session::Parser<'d, ID> for Connector<'s, ID, P, O>
where
    ID: 's,
    P: Route<'d, ID>,
    P::Tag: 's,
    P::State: 's,
{
    type Mode = mode::Stored;
    type Response = response::Commit<net::Output<'s, 'd, ID, P>>;
}

impl<'d, ID: Identity, P, O> session::Output<'d, ID> for Connector<'_, ID, P, O>
where
    P: Kind<'d, ID>,
{
    fn flush<'w, W: dope::manifold::network::wire::Spec + 'w>(
        &mut self,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
        input: dope::manifold::client::session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        let id = ctx.conn_id;
        self.root.input(id, input, ctx.close_status(), ctx.region());
    }
}

impl<'d, ID: Identity, P, O> session::Target<'d, ID, { u32::MAX as usize }>
    for Connector<'_, ID, P, O>
where
    P: Kind<'d, ID>,
    Self: session::Parser<'d, ID> + session::Retirement<'d, ID> + session::Scheduling<'d, ID>,
{
}

impl<'s, 'd: 's, ID: Identity, P, O> Source<'d, ID>
    for Connector<'s, ID, P, O>
where
    Self: session::Parser<'d, ID, Requests = request::Enabled, Send = pool::Cursor>,
    P: Route<'d, ID>,
{
    fn drain<'w, 'turn, W: Spec + 'd>(
        &self,
        turn: &mut Turn<'turn, 'd, Connection<'w, 'd, ID, Self, W>, Self::Send, ID>,
    ) where
        'd: 'w,
    {
        let (mut requests, _) = turn.requests();
        let _ = self.root.protocol().io.drain_ready(&mut requests);
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    admit::Register<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, ID>) -> app::Admission {
        let protocol = self.root.protocol();
        match protocol.transport.try_activate(&protocol.io, entry) {
            Ok(()) => app::Admission::Attached,
            Err(error) => self.root.reject(entry.completion(), error),
        }
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    session::Connected<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
{
    type Activation = Registered;

    fn connect(
        &mut self,
        attempt: attempt::Completion<'_, 'd, ID>,
        _: socket::Addr,
        mut ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let conn = ctx.connection();
        match self.root.try_connect(attempt, conn, &mut ctx.driver) {
            Ok(()) => {}
            Err(route::Connect::Open(error)) => {
                ctx.close.request(error.close());
            }
            Err(route::Connect::Mailbox(_cause, _outcome)) => {
                ctx.close
                    .request(close::Directive::reconnect(close::Reason::Local(
                        close::LocalOrigin::Superseded,
                    )));
            }
        }
    }
}

impl<'s, 'w: 's, 'd: 's, ID, W, F, O>
    session::Failed<'d, ID>
    for Connector<'s, ID, channel::Port<'w, 'd, ID, W, F>, O>
where
    ID: Identity,
    W: wire::Spec + 'w,
    F: 'w + report::Policy<terminal::Error<'w, W>>,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.root.protocol.transport.waiters.wake_io();
    }
}

impl<'s, 'w: 's, 'd: 's, ID, W, F, O>
    session::Exhausted<'d, ID>
    for Connector<'s, ID, channel::Port<'w, 'd, ID, W, F>, O>
where
    ID: Identity,
    W: wire::Spec + 'w,
    F: 'w + report::Policy<terminal::Error<'w, W>>,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        if self.root.exhausted.get().is_none() {
            self.root.exhausted.set(Some(cause));
        }
        let waiters = &self.root.protocol.transport.waiters;
        waiters.begin_drain();
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    session::Retirement<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
{
    type Drain = Ready;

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
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let id = ctx.conn_id;
        self.root.protocol().transport.pool.failed(
            ctx.region(),
            id,
            report::Failure::Receive(error),
        );
    }

    fn disconnect(&mut self, ctx: turns::Retired<'_, 'd, Self::ConnState, ID, Self>) {
        let (drained, _, token) = ctx.into_parts();
        net::Pool::finish_close(self, drained, token);
    }

    fn quarantine(
        &self,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let region = &mut regions.0;
        self.root
            .protocol()
            .transport
            .pool
            .begin_close(region, conn);
    }

    fn clear_send<'turn>(
        &self,
        conn: conn::Id<'d, ID>,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = ctx.parts();
        match self.root.protocol().io.retire(conn, work, region) {
            std::ops::ControlFlow::Break(done) => done,
            std::ops::ControlFlow::Continue(mut drain) => {
                while let o3::mem::quota::Admission::Item(body) = drain.take() {
                    drop(body);
                }
                drain.finish()
            }
        }
    }

    fn clear_recv<'turn>(
        &self,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = ctx.parts();
        let pool = &self.root.protocol().transport.pool;
        pool.retire(conn, work, region, reason)
    }
}

impl<'s, 'd, ID: Identity, O> session::Failed<'d, ID>
    for Connector<'s, ID, Port<'d, ID>, O>
{
    fn failed(
        &mut self,
        attempt: attempt::Completion<'_, 'd, ID>,
        cause: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.root.fail(&attempt, Failure::Attempt(cause));
    }
}

impl<'s, 'd, ID: Identity, O> session::Exhausted<'d, ID>
    for Connector<'s, ID, Port<'d, ID>, O>
{
    fn exhaust(
        &mut self,
        attempt: attempt::Completion<'_, 'd, ID>,
        cause: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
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

impl<'s, 'w, 'd, W, ID: Identity, P, O> policy::Compatible<'w, 'd, W, ID>
    for Connector<'s, ID, P, O>
where
    W: Spec + 'w,
    P: Kind<'d, ID> + end::Sink<'w, 'd, W, ID>,
    O: start::Sink<'w, 'd, W, ID>,
{
    type Open = O;
    type Terminal = P;

    fn open(&self) -> &Self::Open {
        &self.open
    }

    fn terminal(&self) -> &Self::Terminal {
        self.root
    }
}

impl<'s, 'd: 's, ID: Identity, P, O>
    session::Scheduling<'d, ID> for Connector<'s, ID, P, O>
where
    P: Route<'d, ID>,
    Self: session::Session<'d, ID>,
{
    fn inbound(
        &self,
        conn: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        self.root.protocol()
            .transport
            .pool
            .directory
            .idle_window(conn.index().into_usize())
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }

    fn park(&mut self, park: &mut Park<'_, '_, 'd>) {
        let work = park.work();
        let region = &mut park.regions().0;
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

const _: () = assert!(
    mem::size_of::<
        Connector<
            'static,
            KeyTag<0>,
            channel::Port<'static, 'static>,
        >,
    >() == mem::size_of::<&()>()
);
