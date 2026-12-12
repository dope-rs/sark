use crate::client::Output;
use dope::manifold::app::{Maintain, Park};
use dope::manifold::client::app::Stop;
use std::{cell, num::NonZero, ops::ControlFlow};

use dope::core::client;
use dope::core::driver::{self, settings::Resource};
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake;
use dope::manifold::app::{creation, env};
use dope::manifold::client::conn::engine;
use dope::manifold::client::session::ingress;
use dope::manifold::client::{port, side};
use dope::manifold::network::conn::pool::change;
use dope::manifold::network::wire;
use dope::manifold::service;
use dope::manifold::service::{bindings::failures, discover, health, sync};
use dope::net;
use dope::runtime::random::HashState;
use o3::{base::cell::region, buffer::resident, depot::{capacity::Count, queue::resident::Fixed}};
use wake::{fanout, queue, table};

use crate::client::manifold::{
    Driver, Setup,
    conn::State,
    ops::cancels::{self, sealed},
    settings,
};

mod handle;
mod unary;

pub use handle::Handle;
pub use unary::Unary;

type Addr<E> = <<E as env::Spec>::Transport as net::Transport>::Addr;
type Grant<'d, ID> = (
    &'d mut (
        resident::Domain,
        <Setup<ID> as Resource>::Domains,
    ),
    region::Seed<'d, <ID as Identity>::Path>,
);
type Machine<'life, 'd, ID, E, H> = engine::Machine<
    'life,
    'd,
    ID,
    Driver<'life, 'd, ID>,
    service::Pool<
        'd,
        ID,
        <E as env::Spec>::Transport,
        sync::Preserve,
        Addr<E>,
        16,
        discover::Silent<{ u32::MAX as usize }>,
    >,
    E,
    side::Disabled,
    H,
>;

pub(in crate::client::manifold) struct Shared<'d, ID: Identity> {
    pub(in crate::client::manifold) change_waiters: fanout::Set<'d>,
    pub(in crate::client::manifold) sender_waiters: queue::Queue<'d, Fixed<1>>,
    pub(in crate::client::manifold) completion_waiters: table::Table<'d>,
    sender_wake: cell::Cell<SenderWake>,
    pub(in crate::client::manifold) state: region::Value<region::Identity<'d, 1>, State<'d, ID>>,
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
            self.publish(state.owner_cap());
        }
    }

    pub(in crate::client::manifold) fn publish(&self, slots: usize) {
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

    pub(in crate::client::manifold) fn get_mut<'a>(
        &'a self,
        token: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> &'a mut State<'d, ID> {
        let state = token.borrow_mut(&self.state);
        self.drain(state);
        state
    }

    pub(in crate::client::manifold) fn drain(
        &self,
        state: &mut State<'d, ID>,
    ) -> cancels::Empty<'_, 'd, ID> {
        let mut changed = false;
        let idle = loop {
            let (conn, key, stream) = match sealed::pop(&self.cancels) {
                Ok(call) => call,
                Err(idle) => break idle,
            };
            let target = if let Some(active) = state.phase.get_mut(conn) {
                changed = true;
                active
                    .session
                    .cancel(&mut state.input, stream, &self.completion_waiters)
            } else {
                None
            };
            if target.is_none() {
                match key {
                    cancels::Key::Unary(key) => {
                        changed |= matches!(
                            state.input.claims.cancel_unary(key, &mut state.input.fault),
                            crate::client::receive::Cancel::Complete(_)
                        );
                    }
                    cancels::Key::Stream(key) => {
                        changed |= matches!(
                            state.input.claims.cancel_feed(key, &mut state.input.fault),
                            crate::client::receive::Cancel::Complete(_)
                        );
                    }
                    cancels::Key::Call(_) => {}
                }
            }
        };
        if changed {
            if let Some((_, active)) = state.phase.parser() {
                active
                    .session
                    .refill(&mut state.input, &self.completion_waiters);
                active.ready.wake();
            }
            self.wake_space(state);
        }
        idle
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
    pub(in crate::client::manifold) retained: usize,
    pub(in crate::client::manifold) io: port::Port<'d, Output<'d>, ID>,
    pub(in crate::client::manifold) shared: Shared<'d, ID>,
}

impl<'d, ID: Identity + 'd> Port<'d, ID> {
    pub fn try_bind<'life, E, B, H>(
        &'life self,
        plan: Setup<ID>,
        set: service::Snapshot<service::Endpoint<Addr<E>, Addr<E>>>,
        wire: B,
        failure: H,
        driver: &mut driver::Local<'d>,
        (domains, seed): Grant<'d, ID>,
    ) -> Result<Machine<'life, 'd, ID, E, H>, creation::Error>
    where
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: net::Transport<Addr: Eq>,
        B: change::Prepare<'life, 'd, ID, E::Wire>,
        H: failures::Source<Driver<'life, 'd, ID>>,
    {
        let (origin, leaf) = seed.split();
        let budget = domains
            .0
            .try_budget(self.retained, origin)
            .map_err(creation::Error::Resident)?;
        let ingress = ingress::Plan::external(
            ingress::Admit::new(budget),
            Count::EMPTY,
        );
        let target = Driver::new(self, budget);
        let hash = HashState::new(driver, health::Domain::for_id(ID::ID.raw()));
        plan.bind(wire, hash, (), leaf, &mut domains.1)
            .prepare::<_, _, _, sync::Preserve, _, E, 16>(ingress, failure, target, set, driver)
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life> client::Provider<'d> for &'life Port<'d, ID> {
    type Client<'app>
        = Handle<'app, 'life, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        Handle::new(*source.get_ref(), bound)
    }
}

impl<'d, ID: Identity> Maintain<'d> for &Shared<'d, ID> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        self.get_mut(&mut regions.1);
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
}

impl<ID: Identity> Stop for &Port<'_, ID> {
    fn stop(self) {
        self.shared.wake_all();
    }
}
