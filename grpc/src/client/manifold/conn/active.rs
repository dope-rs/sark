use std::{mem, task};

use dope::{
    core::{
        driver::{
            route::{Identity, KeyTag},
            schedule::ready,
        },
        random,
    },
    manifold::client::conn,
};

use sark_http::payload::compress::dynamic::hash;

use crate::client::{
    manifold::{channel::Shared, error},
    session,
    state::plan,
};

pub(in crate::client::manifold) struct Active<'d, ID: Identity> {
    conn: conn::Id<'d, ID>,
    pub(in crate::client::manifold) ready: ready::Target<'d>,
    pub(in crate::client::manifold) session: session::State<'d>,
}

impl<'d, ID: Identity> Active<'d, ID> {
    pub(super) fn new(
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
        protocol: plan::Plan,
        seed: &random::Seed,
    ) -> Result<Self, session::Create> {
        let carrier = protocol
            .carrier
            .open_seeded(hash::Seed::new(seed))
            .map_err(session::Create::Connection)?;
        let conn = lifetime.connection();
        Ok(Self {
            conn,
            ready,
            session: session::State::try_plan(protocol, carrier)?,
        })
    }

    pub(in crate::client::manifold) const fn connection(&self) -> conn::Id<'d, ID> {
        self.conn
    }

    pub(super) fn wake(&self) {
        self.ready.wake();
    }

    pub(super) fn has_output(&self) -> bool {
        self.session.connection.queued() != 0
    }

    pub(super) fn owner_cap(&self) -> usize {
        self.session.egress.available()
    }

    pub(in crate::client::manifold) fn admit<T>(
        &self,
        shared: &Shared<'d, ID>,
        result: task::Poll<Result<T, crate::Status>>,
    ) -> task::Poll<Result<T, error::Error>> {
        let result = match result {
            task::Poll::Ready(result) => result.map_err(error::Error::from),
            task::Poll::Pending => return task::Poll::Pending,
        };
        self.wake();
        if shared.sender_waiters.has_waiters() {
            shared.publish(self.owner_cap());
        }
        task::Poll::Ready(result)
    }
}

const _: () = assert!(
    mem::size_of::<(conn::Id<'static, KeyTag<0>>, ready::Target<'static>)>()
        <= mem::size_of::<conn::Lifetime<'static, KeyTag<0>>>()
);
