use o3::base::Either;
use std::{num::NonZero, ops::ControlFlow};
use bindings::endpoint::State;
use buffer::pool;
use dope::core::{Errno, driver};
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::{Waits, clock};
use dope::core::driver::schedule::app::Work;
use dope::core::driver::schedule::ready::wake::table;
use dope::core::io::{socket, transfer};
use dope::manifold::client::{app, attempt, close, conn, port};
use dope::manifold::client::app::admit::Registered;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::request;
use dope::manifold::client::session::app::drain::Ready;
use dope::manifold::client::session::{codec, policy, response, turns};
use dope::manifold::client::session::protocol::Spec;
use dope::manifold::service::bindings;
use dope::manifold::network::connection::egress;
use dope::manifold::client::open;
use egress::pair;
use o3::{
    base::cell::region,
    buffer,
    mem::{quota, slot},
    buffer::{hold, hold::scope::Deferred, resident, write::consume::scope},
};
use policy::admit;
use port::error::Open;

use crate::{
    client::{
        manifold::{channel::{self, Port}, conn::Pending, error},
    },
};

pub(super) const MAX_CONNECTIONS: usize = u32::MAX as usize;

type Owner<'life, 'd, ID> = State<'life, 'd, Port<'d, ID>, Driver, ID, MAX_CONNECTIONS>;

#[doc(hidden)]
pub struct Driver {
    codec: codec::Bytes,
}

impl Driver {
    pub(super) fn new() -> Self {
        Self {
            codec: codec::Bytes,
        }
    }
}

const _: () = assert!(core::mem::size_of::<Driver>() == 0);

impl<'life, 'd: 'life, ID: Identity>
    Spec<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    type Codec = codec::Bytes;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Response = response::Resume<Pending<'d>, Pending<'d>>;
    type Send = Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>;

    fn codec<'a>(owner: &'a Owner<'life, 'd, ID>) -> &'a Self::Codec {
        &owner.logic().codec
    }

    fn decode<S>(
        owner: &mut Owner<'life, 'd, ID>,
        _: conn::Id<'d, ID>,
        storage: &mut S,
        _: &mut (),
        budget: &resident::Budget<'d>,
        limit: codec::staging::Limit,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) -> codec::Step<response::Delivery<Pending<'d>>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let Some(count) = NonZero::new(storage.as_ref().len()) else {
            return codec::Step::wait(storage, limit, None);
        };
        let input = match buffer::Input::from(storage)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => {
                return codec::Step::rejected(Self::reject(owner, cause, context));
            }
        };
        let delivery = Self::retain(owner, input.defer(budget), context);
        codec::Step::item(input, delivery)
    }

    fn decode_eof<S>(
        owner: &mut Owner<'life, 'd, ID>,
        input: &mut (S, ()),
        budget: &resident::Budget<'d>,
        _: codec::staging::Limit,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) -> Result<codec::Finish<response::Delivery<Pending<'d>>>, response::Delivery<Pending<'d>>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let source = &input.0;
        let len = source.as_ref().len();
        if len == 0 {
            return Ok(codec::Finish::Empty);
        }
        let head = match Deferred::try_plan(source, budget, 0..len) {
            Ok(head) => head,
            Err(cause) => {
                return Err(Self::reject(owner, scope::Error::Range(cause), context));
            }
        };
        Ok(codec::Finish::Item(Self::retain(owner, head, context)))
    }
}

impl Driver {
    fn reject<'life, 'd: 'life, ID: Identity>(
        owner: &mut Owner<'life, 'd, ID>,
        cause: scope::Error,
        context: &mut turns::Context<'_, 'd, (), Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>, ID>,
    ) -> response::Delivery<Pending<'d>> {
        let port = owner.root();
        let conn = context.conn_id;
        let mut parts = context.parts();
        let state = port.shared.get_mut(parts.driver.state_token());
        state.fail(conn, error::Error::Input(cause));
        parts
            .close
            .request(close::Directive::reconnect(close::Reason::Protocol));
        port.shared.wake();
        port.shared.wake_space(state);
        state.signal(conn);
        response::Delivery::Committed
    }

    fn retain<'input, 'life, 'd: 'life, ID: Identity, R: buffer::Cursor + hold::raw::Retain<'d>>(
        owner: &mut Owner<'life, 'd, ID>,
        head: Deferred<'input, 'd, R>,
        context: &mut turns::Context<'_, 'd, (), Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>, ID>,
    ) -> response::Delivery<Pending<'d>>
    where
        'd: 'input,
    {
        let port = owner.root();
        let conn = context.conn_id;
        let mut parts = context.parts();
        let state = port.shared.get_mut(parts.driver.state_token());
        let Some(session) = state.get_mut(conn) else {
            return response::Delivery::Committed;
        };
        let retained = match session.try_bind(*head.budget()) {
            Ok(()) => head
                .bind(
                    sark_h2::INGRESS_RETENTION,
                )
                .try_into()
                .map_err(error::Error::Retention),
            Err(cause) => Err(error::Error::Protocol(cause.into())),
        };
        match retained {
            Ok(head) => response::Delivery::Prepared(Pending::Owner(head)),
            Err(error) => {
                state.fail(conn, error);
                port.shared.wake_all();
                parts
                    .close
                    .request(close::Directive::reconnect(close::Reason::Local(
                        close::LocalOrigin::ResourceFailure,
                    )));
                response::Delivery::Committed
            }
        }
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life>
    policy::Output<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn sent(
        owner: &mut Owner<'life, 'd, ID>,
        conn: conn::Id<'d, ID>,
        _: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = owner.root();
        let state = port.shared.get_mut(token);
        port.shared.wake_space(state);
        if state.has_output(conn) {
            state.signal(conn);
        }
    }

    fn cancel(
        owner: &Owner<'life, 'd, ID>,
        _: slot::Occupied<'_, Self::Send>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = owner.root();
        let state = port.shared.get_mut(token);
        port.shared.wake_space(state);
    }
}

impl<'life, 'd: 'life, ID: Identity>
    policy::Requests<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn drain(
        owner: &Owner<'life, 'd, ID>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = owner.root();
        table::Table::with_source(
            channel::raw::Source { shared: &port.shared, token },
            |state, scope, sink| {
                let done = (scope, sink);
                port.shared.drain(state, &done);
                let _ = port.io.drain_ready(requests);
                state.drain(requests, &done);
            },
        )
    }
}
impl<'life, 'd: 'life, ID: Identity>
    admit::Register<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn register(
        owner: &Owner<'life, 'd, ID>,
        active: &conn::Activation<'_, 'd, ID>,
    ) -> app::Admission {
        match owner.root().io.try_activate(active) {
            Ok(()) => app::Admission::Attached,
            Err(Open::Exhausted) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Capacity(close::Capacity::Transport),
            )),
            Err(Open::Unknown | Open::Occupied) => {
                app::Admission::Rejected(close::Directive::cut_final(close::Reason::Protocol))
            }
        }
    }
}

impl<'life, 'd: 'life, ID: Identity>
    policy::Connected<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    type Activation = Registered;

    fn connect(
        owner: &mut Owner<'life, 'd, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        _: socket::Addr,
        mut ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let port = owner.root();
        let conn = ctx.connection();
        let seed = ctx.driver.driver_ref().random_seed();
        let state = port.shared.get_mut(ctx.driver.state_token());
        if let Err(reason) = state.connect(ctx.lifetime, ctx.ready, seed) {
            ctx.close.request(close::Directive::reconnect(reason));
            return;
        }
        port.shared.cancels.ready(ctx.ready);
        port.shared.wake();
        port.shared.wake_senders();
        state.signal(conn);
    }
}

impl<'life, 'd: 'life, ID: Identity>
    policy::Failed<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn failed(
        owner: &mut Owner<'life, 'd, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        owner.root().shared.wake();
        owner.root().shared.wake_senders();
    }
}

impl<'life, 'd: 'life, ID: Identity>
    policy::Exhausted<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn exhaust(
        owner: &mut Owner<'life, 'd, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        context: &mut driver::Local<'d>,
    ) {
        let port = owner.root();
        port.shared.get_mut(context.state_token()).exhaust(cause);
        port.shared.wake();
        port.shared.wake_senders();
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life>
    policy::Lifecycle<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    type Drain = Ready;

    fn transmit_failed(
        owner: &Owner<'life, 'd, ID>,
        conn: conn::Id<'d, ID>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        let port = owner.root();
        let state = port.shared.get_mut(&mut regions.1);
        state.fail(conn, error::Error::Transmit(failure));
        port.shared.wake_all();
        Some(failure)
    }

    fn io_fail(
        owner: &mut Owner<'life, 'd, ID>,
        failure: Errno,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let port = owner.root();
        let conn = context.conn_id;
        let parts = context.parts();
        let state = port.shared.get_mut(parts.driver.state_token());
        state.fail(conn, error::Error::Transport(failure));
        port.shared.wake_all();
    }

    fn clear_send<'turn>(
        owner: &Owner<'life, 'd, ID>,
        conn: conn::Id<'d, ID>,
        context: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = context.parts();
        let mut drain = match owner.root().io.retire(conn, work, region) {
            std::ops::ControlFlow::Break(result) => return result,
            std::ops::ControlFlow::Continue(drain) => drain,
        };
        while let quota::Admission::Item(value) = drain.take() {
            drop(value);
        }
        drain.finish()
    }

    fn quarantine(
        owner: &Owner<'life, 'd, ID>,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let port = owner.root();
        let state = port.shared.get_mut(&mut regions.1);
        state.retire(conn, reason);
        port.shared.wake_all();
    }

    fn disconnect(
        owner: &mut Owner<'life, 'd, ID>,
        mut context: turns::Retired<'_, 'd, Self::ConnState, ID, Owner<'life, 'd, ID>>,
    ) {
        let reason = context.reason();
        let conn = context.connection();
        let port = owner.root();
        let state = port.shared.get_mut(context.state_token());
        state.disconnect(conn, *reason);
        port.shared.wake_all();
    }
}

impl<'life, 'd: 'life, ID: Identity>
    policy::Scheduling<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Driver
{
    fn progress(
        owner: &Owner<'life, 'd, ID>,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.root().shared.progress()
    }

    fn park<'turn>(
        owner: &mut Owner<'life, 'd, ID>,
        work: Work<'turn, 'd>,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let shared = &owner.root().shared;
        shared.get_mut(&mut regions.1);
        shared.flush_wake(work);
    }

    fn shutdown(owner: &mut Owner<'life, 'd, ID>) {
        let shared = &owner.root().shared;
        shared.wake_all();
    }
}
