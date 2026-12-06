use dope::core::driver::schedule::ready::wake::table;
use o3::buffer::storage::Shared;
use std::{mem, ops};

use crate::client::Requests;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready;
use dope::core::{driver, driver::Seed};
use dope::manifold::client::session::response;
use dope::manifold::client::{close, conn};
use o3::buffer::{pool, resident};

use crate::client::{
    config, io,
    manifold::{channel::Port, error, settings},
    receive::assemble::{Assembler, End, sealed::ingest},
    state::plan,
};

mod active;
mod phase;

pub(in crate::client::manifold) use phase::Phase;

#[doc(hidden)]
pub enum Pending<'d> {
    Owner(Shared<resident::State<'d>>),
    Resume,
}

pub(in crate::client::manifold) struct State<'d, ID: Identity> {
    protocol: plan::Plan,
    pub(in crate::client::manifold) phase: Phase<'d, ID>,
    pub(in crate::client::manifold) input: Assembler<'d>,
    prefixes: pool::Pool,
}

impl<'d, ID: Identity> State<'d, ID> {
    pub(in crate::client::manifold) const fn limits(&self) -> config::Limits {
        self.protocol.limits
    }

    pub(in crate::client::manifold) fn new(
        protocol: plan::Plan,
        layout: pool::Layout,
    ) -> Result<Self, settings::Error> {
        Ok(Self {
            protocol,
            phase: Phase::new(),
            prefixes: pool::Pool::try_from(layout).map_err(settings::Error::Prefixes)?,
            input: Assembler::try_new(protocol.limits).map_err(settings::Error::Ingress)?,
        })
    }

    pub(in crate::client::manifold) fn connect(
        &mut self,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
        seed: &Seed,
    ) -> Result<(), close::Reason> {
        self.phase.connect(lifetime, ready, self.protocol, seed)
    }

    pub(in crate::client::manifold) fn drain(
        &mut self,
        requests: &mut Requests<'_, '_, 'd, ID>,
        waiters: &table::Table<'d>,
    ) {
        let conn = requests.connection();
        let Some(active) = self.phase.get_mut(conn) else {
            return;
        };
        let failure = loop {
            let Some(prefix) = self.prefixes.cursor() else {
                break None;
            };
            match active
                .session
                .flush(&mut self.input, prefix, requests, waiters)
            {
                Ok(io::Flush::Written) => {}
                Ok(io::Flush::Exhausted) => {
                    active.ready.wake();
                    return;
                }
                Ok(io::Flush::Saturated) => return,
                Ok(io::Flush::Empty) => break None,
                Err(failure) => break Some(failure),
            }
        };
        let Some(failure) = failure else {
            if !matches!(self.input.end, End::Open)
                && active.session.calls.records.is_empty()
                && !active.has_output()
                && !active.session.has_pending(&self.input)
            {
                requests.close(close::Directive::reconnect(close::Reason::Remote));
            }
            return;
        };
        match failure {
            io::Failure::Prepare(failure) => {
                self.fail(conn, error::Error::Prepare(failure));
                requests.close(close::Directive::cut_retry(close::Reason::Capacity(
                    close::Capacity::Transport,
                )));
            }
            io::Failure::Payload(failure) => {
                self.fail(conn, error::Error::Payload(failure));
                requests.close(close::Directive::cut_retry(close::Reason::Capacity(
                    close::Capacity::Transport,
                )));
            }
            io::Failure::Reserve(cause) => {
                self.fail(conn, error::Error::Reserve(cause));
                requests.close(close::Directive::cut_retry(close::Reason::Egress(cause)));
            }
            io::Failure::Drive(cause) => {
                self.fail(conn, error::Error::Protocol(cause));
                requests.close(close::Directive::cut_retry(close::Reason::Protocol));
            }
        }
    }
}

impl<'d, ID: Identity> ops::Deref for State<'d, ID> {
    type Target = Phase<'d, ID>;

    fn deref(&self) -> &Self::Target {
        &self.phase
    }
}

impl<ID: Identity> ops::DerefMut for State<'_, ID> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.phase
    }
}
impl<'d> Pending<'d> {
    pub(in crate::client::manifold) fn settle<ID: Identity>(
        mut pending: response::raw::Ready<'_, Self>,
        port: &Port<'d, ID>,
        conn: conn::Id<'d, ID>,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let shared = &port.shared;
        let state = driver.state_token().borrow_mut(&shared.state);
        port.shared.drain(state);
        let item = pending.get_mut();
        if let Some((current, active)) = state.phase.parser()
            && *current == conn
        {
            let output = active.has_output();
            let result = ingest(
                &mut active.session,
                &mut state.input,
                item,
                &shared.completion_waiters,
            );
            if (!output && active.has_output()) || !matches!(state.input.end, End::Open) {
                active.ready.wake();
            }
            match result {
                Ok(read) => {
                    if matches!(item, Self::Owner(_)) || read.is_pending() {
                        pending.block();
                    } else {
                        pending.clear();
                    }
                }
                Err(status) => {
                    pending.clear();
                    state.fail(conn, error::Error::Protocol(status));
                    close.request(close::Directive::reconnect(close::Reason::Protocol));
                }
            }
        } else {
            pending.clear();
        }
        port.shared.wake();
        port.shared.wake_space(state);
    }
}

impl<'d> Iterator for Pending<'d> {
    type Item = Shared<resident::State<'d>>;

    fn next(&mut self) -> Option<Self::Item> {
        match mem::replace(self, Self::Resume) {
            Self::Owner(owner) => Some(owner),
            Self::Resume => None,
        }
    }
}
