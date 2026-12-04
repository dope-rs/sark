//! Driver-bound WebSocket channel and shared wake state.

use dope::manifold::app::{Maintain, Park};
use dope::manifold::client::app;
use dope::manifold::network::conn::egress::metadata::Queue;
use std::{cell, marker::PhantomData, task::Poll, time};

use dope::core::driver;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake;
use dope::core::driver::settings::errors;
use dope::core::executor::task::{Fiber, PollFn, context::Context, wait};
use dope::manifold::client::port::{self, batch::Error};
use dope::manifold::client::{conn, conn::open};
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::conn::egress::metadata::batch;
use dope::manifold::network::conn::identity;
use dope::manifold::service::health;
use dope::net::link::egress::{self, lane::Capacity};
use o3::{base::cell::region, buffer::storage};
use wake::store;

use crate::{
    client::{
        self, codec,
        plan::{Plan, Sequence},
    },
    frame, inbound,
};

mod demand;
mod factory;
mod layout;

pub use demand::Demand;
pub use factory::Factory;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanError {
    Backoff(health::Error),
    Layout(errors::Claim),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Connection {
    Open,
    Closing,
}

pub(super) struct SharedState<'d, ID: Identity> {
    pub(super) conn_id: identity::Binding<conn::Id<'d, ID>, Connection>,
    pub(super) exhausted: cell::Cell<Option<open::Exhaustion>>,
    pub(super) active_waiters: wait::Queue<'d>,
    pub(super) send_waiter: store::Slot<'d>,
    pub(super) send_plan: cell::Cell<Option<batch::Plan>>,
    pub(super) claimed: cell::Cell<bool>,
    wake_pending: cell::Cell<bool>,
    pub(super) rng: Sequence,
}

impl<'d, ID: Identity> SharedState<'d, ID> {
    pub(super) fn new(cap: wait::Capacity, driver: driver::Reference<'d>) -> Self {
        use std::cell::Cell;

        let active = wait::Queue::new(driver, cap);
        Self {
            conn_id: identity::Binding::new(),
            exhausted: Cell::new(None),
            active_waiters: active,
            send_waiter: store::Slot::empty(),
            send_plan: Cell::new(None),
            claimed: Cell::new(false),
            wake_pending: Cell::new(false),
            rng: Sequence::default(),
        }
    }

    pub(super) fn wake(&self) {
        self.wake_pending.set(true);
    }

    pub(super) fn exhaust(&self, cause: open::Exhaustion) {
        if self.exhausted.get().is_none() {
            self.exhausted.set(Some(cause));
        }
        self.wake_waiter();
        self.wake();
    }

    pub(super) fn unavailable(&self) -> crate::client::Error {
        self.exhausted.get().map_or(
            crate::client::Error::NotConnected,
            crate::client::Error::Exhausted,
        )
    }

    pub(super) fn is_closing(&self, conn: conn::Id<'d, ID>) -> bool {
        matches!(self.conn_id.current(), Some((current, Connection::Closing)) if current == conn)
    }

    pub(super) fn close(&self, conn: conn::Id<'d, ID>) {
        if self
            .conn_id
            .replace_if(conn, Connection::Open, Connection::Closing)
            .is_some()
        {
            self.wake_waiter();
            self.wake();
        }
    }

    pub(super) fn set_waiter(&self, plan: batch::Plan, wake: wake::Waker<'d>) {
        self.send_plan.set(Some(plan));
        self.send_waiter.set(wake);
    }

    pub(super) fn clear_waiter(&self) {
        self.send_waiter.clear();
        self.send_plan.set(None);
    }

    pub(super) fn wake_waiter(&self) {
        self.send_plan.set(None);
        self.send_waiter.wake_once();
    }
}

pub struct Port<'d, ID: Identity = KeyTag<0>> {
    pub(super) codec: codec::Codec,
    pub(super) egress: egress::Config,
    pub(super) shared: SharedState<'d, ID>,
    pub(super) io: port::Port<'d, storage::Shared, ID>,
}

impl<'d, ID: Identity> Port<'d, ID> {
    pub fn demand<I>(&self) -> Demand<'_, 'd, I, ID> {
        Demand {
            port: self,
            endpoint: PhantomData,
        }
    }

    /// Reports the selected connection before any permanent opening failure.
    pub fn active(&self) -> Result<bool, open::Exhaustion> {
        if matches!(self.shared.conn_id.current(), Some((_, Connection::Open))) {
            Ok(true)
        } else {
            self.shared.exhausted.get().map_or(Ok(false), Err)
        }
    }

    pub fn capacity(&self) -> Capacity {
        self.io.capacity()
    }

    /// Reconstructs the startup-validated connector plan for custom
    /// generative installers whose discovery is created inside the driver.
    /// Use `watch` with `demand()` and `sync::Preserve` to keep one selected connection.
    pub fn plan(
        &self,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<ID, { u32::MAX as usize }>, PlanError> {
        let spec = Factory::<ID>::spec(&self.codec.config, self.egress, base, max)
            .map_err(PlanError::Backoff)?;
        let lanes = self.capacity().count().get();
        plan::Plan::new(lanes, spec).map_err(PlanError::Layout)
    }

    pub(super) fn send<'b>(
        &'b self,
        opcode: u8,
        data: &'b [u8],
    ) -> impl Fiber<'d, Output = Result<(), client::Error>> + 'b
    where
        'd: 'b,
    {
        PollFn::new(move |cx: &mut Context<'_, 'd>| {
            Poll::Ready(
                self.try_plan(opcode, data)
                    .and_then(|plan| self.try_commit(cx.region_token(), plan)),
            )
        })
    }

    pub(super) fn close<'b>(
        &'b self,
        close: inbound::Close<'b>,
    ) -> impl Fiber<'d, Output = Result<(), client::Error>> + 'b
    where
        'd: 'b,
    {
        PollFn::new(move |cx: &mut Context<'_, 'd>| {
            Poll::Ready(
                Plan::one(0x8, close.payload())
                    .and_then(|plan| self.try_commit(cx.region_token(), plan)),
            )
        })
    }

    pub(super) fn try_plan<'a>(
        &self,
        opcode: u8,
        data: &'a [u8],
    ) -> Result<Plan<'a>, client::Error> {
        if data.len() > self.codec.config.max_message_size.get() {
            return Err(client::Error::Payload {
                actual: data.len(),
                maximum: self.codec.config.max_message_size.get(),
            });
        }
        let frames =
            frame::Frames::new(opcode, data, self.codec.config.max_outbound_frame_payload)?;
        Plan::new(frames)
    }

    pub(super) fn try_commit(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        plan: Plan<'_>,
    ) -> Result<(), client::Error> {
        let shared = &self.shared;
        let (conn, state) = shared
            .conn_id
            .current()
            .ok_or_else(|| shared.unavailable())?;
        plan.admits(state)?;
        let sender = self.io.sender(conn).ok_or_else(|| shared.unavailable())?;
        let mut draft = match sender.try_batch(region, plan.batch()) {
            Ok(draft) => draft,
            Err(Error::Inactive) => {
                shared.conn_id.clear(conn);
                shared.wake();
                return Err(client::Error::Inactive);
            }
            Err(Error::Admission(error)) => {
                return Err(client::Error::Admission(error));
            }
        };
        plan.encode(&shared.rng, &mut draft)?;
        draft.publish().map_err(client::Error::Incomplete)?;
        sender.mark_ready();
        if plan.is_close() {
            shared.close(conn);
        }
        Ok(())
    }

    pub(super) fn try_final(
        &self,
        conn: conn::Id<'d, ID>,
        sink: &Queue<'_, 'd, storage::Shared>,
        region: &mut region::Token<region::Identity<'d>>,
        plan: Plan<'_>,
    ) -> Result<(), client::Error> {
        if let Some((current, state)) = self.shared.conn_id.current()
            && current == conn
        {
            plan.admits(state)?;
        }
        let mut draft =
            batch::Draft::try_new(*sink, region, plan.batch()).map_err(client::Error::Admission)?;
        plan.encode(&self.shared.rng, &mut draft)?;
        draft.publish().map_err(client::Error::Incomplete)?;
        if plan.is_close() {
            self.shared.close(conn);
        }
        Ok(())
    }
}

impl<'d, ID: Identity> Maintain<'d> for &SharedState<'d, ID> {
    fn park(self, Park { work, .. }: Park<'_, '_, 'd>) {
        use dope::core::executor::task::wait::WakeStatus;
        if self.wake_pending.get() && self.active_waiters.wake(work) == WakeStatus::Complete {
            self.wake_pending.set(false);
        }
    }
}

impl<'d, ID: Identity> app::Prepare<'d, codec::Status, storage::Shared, ID>
    for &SharedState<'d, ID>
{
    fn prepare(self, _: app::Output<'_, 'd, codec::Status, storage::Shared, ID>) {
        self.wake_waiter();
    }
}

impl<ID: Identity> app::Stop for &SharedState<'_, ID> {
    fn stop(self) {
        self.wake_waiter();
        self.wake();
    }
}
