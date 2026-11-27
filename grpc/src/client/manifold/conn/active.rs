use std::{mem, task};

use dope::{
    core::{
        driver::{
            route::{Identity, KeyTag},
            schedule::ready,
        },
        random,
    },
    manifold::client::{conn, session::response},
};
use o3::buffer::resident;

use crate::client::{
    call,
    manifold::{channel::Shared, conn::{Pending, Progress}, error},
    session,
    state::plan,
};

pub(in crate::client::manifold) struct Active<'d, ID: Identity> {
    conn: conn::Id<'d, ID>,
    pub(in crate::client::manifold) ready: ready::Target<'d>,
    pub(in crate::client::manifold) session:
        session::Session<'d, 'd, resident::Shared<'d>>,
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
            .open_seeded(seed)
            .map_err(session::Create::Connection)?;
        let conn = lifetime.connection();
        Ok(Self {
            conn,
            ready,
            session: session::Session::try_plan(protocol, carrier)?,
        })
    }

    pub(in crate::client::manifold) const fn connection(&self) -> conn::Id<'d, ID> {
        self.conn
    }

    pub(super) fn wake(&self) {
        self.ready.wake();
    }

    pub(super) fn has_output(&self) -> bool {
        self.session.outbound_len() != 0
    }

    pub(super) fn owner_cap(&self) -> usize {
        self.session.owner_cap()
    }

    pub(in crate::client::manifold) fn admit<T>(
        &self,
        shared: &Shared<'d, ID>,
        result: call::Admission<T>,
    ) -> task::Poll<Result<T, error::Error>> {
        let result = match result {
            call::Admission::Ready(value) => Ok(value),
            call::Admission::Pending => return task::Poll::Pending,
            call::Admission::Rejected(status) => Err(status.into()),
        };
        self.wake();
        if shared.sender_waiters.has_waiters() {
            shared.publish_capacity(self.owner_cap());
        }
        task::Poll::Ready(result)
    }

    pub(super) fn resume<R: crate::client::receive::policies::Policy>(
        &mut self,
        pending: response::Item<Pending<'d>>,
        done: &R,
    ) -> Result<Progress<'d>, crate::Status> {
        let output = self.has_output();
        let mut owner = None;
        let result = match pending.into_inner() {
            Pending::Owner(input) => {
                let mut source = Some(input).into_iter();
                let result = self.session.ingest_many_on(&mut source, done);
                owner = source.next();
                result
            }
            Pending::Resume => self.session.resume_on(done),
        };
        if !output && self.has_output() {
            self.wake();
        }
        result?;
        let pending = match owner {
            Some(owner) => Some(Pending::Owner(owner)),
            None if self.session.is_blocked() => Some(Pending::Resume),
            None => None,
        };
        Ok(match pending {
            Some(pending) => Progress::Blocked(pending),
            None if self.session.state.ingress.closed
                && self.session.state.calls.responses().next().is_none() =>
            {
                Progress::Drained
            }
            None => Progress::Ready,
        })
    }
}

const _: () = assert!(
    mem::size_of::<(conn::Id<'static, KeyTag<0>>, ready::Target<'static>)>()
        <= mem::size_of::<conn::Lifetime<'static, KeyTag<0>>>()
);
