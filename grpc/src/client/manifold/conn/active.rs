use dope::core::driver::{Seed, route::Identity, schedule::ready};
use o3::buffer::resident;
use std::task;

use sark_core::http::payload::compress::dynamic::hash;

use crate::client::{
    manifold::{channel::Shared, error},
    session,
    state::plan,
};

pub(super) enum Admission {
    Open,
    ReadingEof,
    Retired,
}

pub(in crate::client::manifold) struct Active<'d> {
    pub(super) mode: Admission,
    pub(in crate::client::manifold) ready: ready::Target<'d>,
    pub(in crate::client::manifold) session: session::State<'d>,
}

impl<'d> Active<'d> {
    pub(super) fn new<P: resident::Payer>(
        ready: ready::Target<'d>,
        protocol: &plan::Plan,
        seed: &Seed,
        budget: resident::Budget<'d, P>,
    ) -> Result<Self, session::Create> {
        let carrier = protocol
            .carrier
            .open_seeded(hash::Seed::new(seed))
            .map_err(session::Create::Connection)?
            .bound(budget);
        Ok(Self {
            mode: Admission::Open,
            ready,
            session: session::State::try_plan(protocol, carrier)?,
        })
    }

    pub(in crate::client::manifold) fn has_output(&self) -> bool {
        self.session.connection.protocol().queued() != 0
    }

    pub(super) fn owner_cap(&self) -> usize {
        self.session.egress.available()
    }

    pub(in crate::client::manifold) fn admit<T>(
        &self,
        shared: &Shared<'d, impl Identity>,
        result: task::Poll<Result<T, crate::Status>>,
    ) -> task::Poll<Result<T, error::Error>> {
        let result = match result {
            task::Poll::Ready(result) => result.map_err(error::Error::from),
            task::Poll::Pending => return task::Poll::Pending,
        };
        self.ready.wake();
        if shared.sender_waiters.has_waiters() {
            shared.publish(self.owner_cap());
        }
        task::Poll::Ready(result)
    }
}
