use dope::manifold::network::conn::egress::metadata;
use o3::buffer::storage::Shared;
use std::task;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake;
use dope::manifold::client::{conn, conn::open};
use o3::base::cell::region;

use crate::client::{self, channel, plan};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claimed;

/// The connector's exclusive capacity waiter, retained until this driver drops.
pub struct Driver<'app, 'life: 'app, 'd: 'life, B: ?Sized, ID: Identity = KeyTag<0>> {
    pub(super) handle: client::Handle<'app, 'life, 'd, B, ID>,
}

impl<B: ?Sized, ID: Identity> Driver<'_, '_, '_, B, ID> {
    /// Cancels only this driver's outstanding capacity registration.
    pub fn clear_waiter(&mut self) {
        self.handle.port.shared.clear_waiter();
    }
}

impl<'d, B: ?Sized, ID: Identity> Driver<'_, '_, 'd, B, ID> {
    /// Waits for an open connection using this driver's exclusive wake slot.
    /// An active connection preserves any outstanding capacity registration.
    pub fn poll_active(
        &mut self,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), open::Exhaustion>> {
        match self.handle.port.active() {
            Ok(true) => task::Poll::Ready(Ok(())),
            Ok(false) => {
                let shared = &self.handle.port.shared;
                shared.send_plan.set(None);
                shared.send_waiter.set(wake);
                task::Poll::Pending
            }
            Err(cause) => {
                self.clear_waiter();
                task::Poll::Ready(Err(cause))
            }
        }
    }

    /// Enqueues text, retaining this driver's waiter while capacity is exhausted.
    pub fn poll_text(
        &mut self,
        local: &mut region::Token<region::Identity<'d>>,
        data: &str,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<(), client::Error>> {
        let port = self.handle.port;
        let plan = match port.try_plan(0x1, data.as_bytes()) {
            Ok(plan) => plan,
            Err(error) => {
                self.clear_waiter();
                return task::Poll::Ready(Err(error));
            }
        };
        match port.try_commit(local, plan) {
            Err(client::Error::Admission(_)) => {
                port.shared.send_plan.set(Some(plan.batch()));
                port.shared.send_waiter.set(wake);
                task::Poll::Pending
            }
            result => {
                self.clear_waiter();
                task::Poll::Ready(result)
            }
        }
    }
}

impl<B: ?Sized, ID: Identity> Drop for Driver<'_, '_, '_, B, ID> {
    fn drop(&mut self) {
        self.clear_waiter();
        self.handle.port.shared.claimed.set(false);
    }
}

const _: () = assert!(size_of::<Driver<'static, 'static, 'static, ()>>() == size_of::<usize>());

pub struct Sender<'a, 'd, ID: Identity = KeyTag<0>> {
    sink: metadata::Queue<'a, 'd, Shared>,
    port: &'a channel::Port<'d, ID>,
    region: &'a mut region::Token<region::Identity<'d>>,
    conn: conn::Id<'d, ID>,
}

impl<'a, 'd, ID: Identity> Sender<'a, 'd, ID> {
    pub(super) fn new(
        conn: conn::Id<'d, ID>,
        sink: metadata::Queue<'a, 'd, Shared>,
        port: &'a channel::Port<'d, ID>,
        region: &'a mut region::Token<region::Identity<'d>>,
    ) -> Self {
        Self {
            sink,
            port,
            region,
            conn,
        }
    }

    pub fn binary(&mut self, data: &[u8]) -> Result<(), client::Error> {
        let plan = self.port.try_plan(0x2, data)?;
        self.send(plan)
    }

    pub fn close(&mut self, close: crate::inbound::Close<'_>) -> Result<(), client::Error> {
        self.send(plan::Plan::one(0x8, close.payload())?)
    }

    pub(super) fn reply(&mut self, reply: crate::inbound::Reply<'_>) -> Result<(), client::Error> {
        if reply.opcode() == 0x8 && self.port.shared.is_closing(self.conn) {
            return Ok(());
        }
        self.send(plan::Plan::one(reply.opcode(), reply.payload())?)
    }

    fn send(&mut self, plan: plan::Plan<'_>) -> Result<(), client::Error> {
        self.port
            .try_final(self.conn, &self.sink, self.region, plan)
    }
}
