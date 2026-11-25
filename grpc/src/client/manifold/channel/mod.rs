use o3::base::Either;
use std::{cell, num::NonZero, ops::ControlFlow};

use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::app;
use dope::core::driver::schedule::ready::wake;
use dope::manifold::app::{Host, creation, env};
use dope::manifold::client::{conn, port, session};
use dope::manifold::client::session::codec::staging;
use dope::manifold::client::session::ingress;
use dope::manifold::network::client::Pool;
use dope::manifold::network::client::topology::plan;
use dope::manifold::service;
use dope::manifold::service::{bindings, health, sync};
use dope::manifold::service::bindings::endpoint;
use dope::net;
use dope::manifold::network::connection::egress::pair;
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use dope::runtime::client;
use dope::runtime::random::HashState;
use o3::{
    base::cell::region,
    buffer::{pool, resident},
    depot::queue::resident::Fixed,
};
use sark_h2::stream;
use wake::{fanout, queue, table};

use crate::client::{
    manifold::{Driver, conn::State, ops::cancels, settings},
};

mod handle;
mod unary;

pub use handle::Handle;
pub use unary::Unary;

pub(in crate::client::manifold) struct Shared<'d, ID: Identity> {
    pub(in crate::client::manifold) change_waiters: fanout::Set<'d>,
    pub(in crate::client::manifold) sender_waiters: queue::Queue<'d, Fixed<1>>,
    completion_waiters: table::Table<'d>,
    sender_wake: cell::Cell<SenderWake>,
    state: region::Value<region::Identity<'d, 1>, State<'d, ID>>,
    pub(in crate::client::manifold) cancels: cancels::Queue<'d, ID>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SenderWake {
    None,
    Capacity(NonZero<usize>),
    All,
}

impl<'d, ID: Identity> Shared<'d, ID> {
    pub(in crate::client::manifold) fn progress(&self) -> ControlFlow<()> {
        if self.change_waiters.has_pending()
            || self.sender_wake.get() != SenderWake::None
            || self.completion_waiters.is_draining()
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(in crate::client::manifold) fn wake(&self) {
        self.change_waiters.publish();
    }

    pub(in crate::client::manifold) fn wake_all(&self) {
        self.wake();
        self.wake_senders();
        if self.completion_waiters.has_waiters() && !self.completion_waiters.is_draining() {
            self.completion_waiters.begin_drain();
        }
    }

    pub(in crate::client::manifold) fn wake_space(&self, state: &State<'d, ID>) {
        if self.sender_waiters.has_waiters() {
            self.publish_capacity(state.owner_cap());
        }
    }

    pub(in crate::client::manifold) fn publish_capacity(&self, slots: usize) {
        let Some(slots) = NonZero::new(slots) else {
            return;
        };
        self.sender_wake.set(match self.sender_wake.get() {
            SenderWake::None => SenderWake::Capacity(slots),
            SenderWake::Capacity(pending) => SenderWake::Capacity(pending.max(slots)),
            SenderWake::All => SenderWake::All,
        });
    }

    pub(in crate::client::manifold) fn wake_senders(&self) {
        if self.sender_waiters.has_waiters() {
            self.sender_wake.set(SenderWake::All);
        }
    }

    pub(in crate::client::manifold) fn flush_wake(&self, work: app::Work<'_, 'd>) {
        loop {
            match self.change_waiters.drain_one(work) {
                wake::Drain::Woke => {}
                wake::Drain::Empty => break,
                wake::Drain::Exhausted => return,
            }
        }
        let mut pending = self.sender_wake.get();
        while pending != SenderWake::None {
            let Some(lease) = work.lease() else {
                self.sender_wake.set(pending);
                return;
            };
            if self.sender_waiters.wake_one::<0>() == wake::Once::Empty {
                break;
            }
            drop(lease.commit());
            if let SenderWake::Capacity(count) = &mut pending {
                let Some(left) = NonZero::new(count.get() - 1) else {
                    break;
                };
                *count = left;
            }
        }
        self.sender_wake.set(SenderWake::None);
        loop {
            match self.completion_waiters.drain_one(work) {
                wake::Drain::Woke => {}
                wake::Drain::Empty => break,
                wake::Drain::Exhausted => return,
            }
        }
    }

    pub(in crate::client::manifold) fn get_mut<'a>(
        &'a self,
        token: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> &'a mut State<'d, ID> {
        table::Table::with_source(
            raw::Source { shared: self, token: &mut *token },
            |state, scope, sink| {
                self.drain(state, &(scope, sink));
            },
        );
        token.borrow_mut(&self.state)
    }

    pub(in crate::client::manifold) fn drain(
        &self,
        state: &mut State<'d, ID>,
        done: &impl crate::client::receive::policies::Policy,
    ) -> cancels::Empty<'_, 'd, ID> {
        let mut changed = None;
        let idle = loop {
            let (conn, call) = match self.cancels.pop() {
                Ok(call) => call,
                Err(idle) => break idle,
            };
            if let Some(session) = state.get_mut(conn) {
                call.cancel(session, done);
                changed = Some(conn);
            }
        };
        if let Some(conn) = changed {
            if let Some(session) = state.get_mut(conn) {
                session.state.refill(done);
            }
            self.wake_space(state);
            state.signal(conn);
        }
        idle
    }

    pub(in crate::client::manifold) fn register<T>(
        &self,
        state: &mut State<'d, ID>,
        conn: conn::Id<'d, ID>,
        key: cancels::Key,
        stream: stream::Key,
        value: T,
        done: &impl crate::client::receive::policies::Policy,
    ) -> cancels::Registered<T> {
        self.drain(state, done).register(conn, key, stream, value)
    }

    pub(in crate::client::manifold) fn try_new(
        capacity: NonZero<usize>,
        state: State<'d, ID>,
        driver: driver::Reference<'d>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<Self, settings::Error> {
        let limits = state.limits();
        let claims = limits.slots();
        let calls = limits.call_count().get();
        let offset = limits.unary_count().get();
        Ok(Self {
            change_waiters: fanout::Set::try_new(driver, capacity.get())
                .map_err(settings::Error::Change)?,
            sender_waiters: queue::Queue::try_new(driver, capacity.get(), Fixed::<1>)
                .map_err(settings::Error::Sender)?,
            completion_waiters: table::Table::try_new(driver, claims)
                .map_err(settings::Error::Completion)?,
            sender_wake: cell::Cell::new(SenderWake::None),
            state: token.bind(state),
            cancels: cancels::Queue::try_new(claims, calls, offset)?,
        })
    }
}

pub struct Port<'d, ID: Identity = KeyTag<0>> {
    pub(in crate::client::manifold) ingress: ingress::Plan<ingress::Local>,
    pub(in crate::client::manifold) io:
        port::Port<'d, Either<pool::Cursor, pair::Source<resident::Shared<'d>>>, ID>,
    pub(in crate::client::manifold) shared: Shared<'d, ID>,
}


impl<'d, ID: Identity + 'd> Port<'d, ID> {
    pub fn try_bind<'life, E>(
        &'life self,
        plan: plan::Plan<ID, { u32::MAX as usize }, plan::Standard, plan::Local<staging::Direct>>,
        set: service::Snapshot<service::Endpoint<
            <E::Transport as net::Transport>::Addr, <E::Transport as net::Transport>::Addr,
        >>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Host<Pool<
        'd, 'd, ID, { u32::MAX as usize },
        bindings::Bound<'life, 'd, Self, Driver, ID, { u32::MAX as usize }>,
        sync::Preserve, <E::Transport as net::Transport>::Addr, E,
    >>, creation::Error>
    where
        E: env::Spec<Wire = wire::Identity>,
        E::Transport: net::Transport<Addr: Eq>,
    {
        let target = bindings::Bound::bind(self, Driver::new());
        let setup = session::Setup::new(target, self.ingress);
        let hash = HashState::new(driver, health::Domain::for_id(ID::ID.raw()));
        plan.bind(domain::Local::new(wire::Identity), hash)
            .prepare::<_, _, sync::Preserve, _, E, 16>(setup, set, driver)
            .map(Host::new)
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life>
    endpoint::Provider<'life, 'd, ID, { u32::MAX as usize }> for Port<'d, ID>
{
    type Client<'app, P: ?Sized + 'app>
        = Handle<'app, 'life, 'd, P, ID>
    where
        'life: 'app,
        'd: 'app;

    fn provide<'app, P: ?Sized + 'app>(
        &'life self,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self::Client<'app, P>
    where
        'life: 'app,
        'd: 'app,
    {
        Handle::new(self, bound)
    }
}

pub(in crate::client::manifold) mod raw {
    use super::{Shared, State, region, table};
    use crate::client::receive::{self, policies::Policy};
    use dope::core::driver::route::Identity;
    use o3::base::num::bounded;
    use table::raw::Index as _;

    pub(in crate::client::manifold) struct Source<'a, 'target, 'd, ID: Identity> {
        pub(in crate::client::manifold) shared: &'target Shared<'d, ID>,
        pub(in crate::client::manifold) token: &'a mut region::Token<region::Identity<'d, 1>>,
    }

    // State and its table use the same immutable Limits. Reconnection retains
    // that plan, and the region token keeps the exact state exclusively borrowed.
    unsafe impl<'a, 'target: 'a, 'd: 'target, ID: Identity>
        table::raw::Source<'a, 'target, 'd> for Source<'a, 'target, 'd, ID>
    where
        State<'d, ID>: 'a,
    {
        type State = State<'d, ID>;

        fn parts(self) -> (&'a mut Self::State, &'target table::Table<'d>) {
            (
                self.token.borrow_mut(&self.shared.state),
                &self.shared.completion_waiters,
            )
        }
    }

    pub(in crate::client::manifold) struct Index<'scope>(
        pub(in crate::client::manifold) receive::Index,
        pub(in crate::client::manifold) table::Scope<'scope>,
    );

    // Only indices admitted by the source's Claims are branded in its scope.
    // Limits admits unary + stream slots <= u32::MAX; each live index is smaller.
    unsafe impl<'scope> table::raw::Index<'scope> for Index<'scope> {
        fn index(self) -> bounded::U32<0, { u32::MAX - 1 }> {
            let Self(index, _scope) = self;
            unsafe { bounded::raw::u32(index.index() as u32) }
        }
    }

    impl<'scope> Policy for (table::Scope<'scope>, table::Sink<'scope, '_, '_>) {
        fn complete(&self, index: receive::Index) {
            Index(index, self.0).wake(&self.1);
        }
    }
}
