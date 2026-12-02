use dope::core::driver::schedule::ready::wake::table;
use o3::base::Either;
use o3::buffer::storage::Shared;
use std::{convert::Infallible, mem, ops};

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready;
use dope::core::{driver, random};
use dope::manifold::client::app::request;
use dope::manifold::client::session::response::flow;
use dope::manifold::client::{close, conn};
use dope::manifold::network::connection::egress::pair;
use o3::buffer::{pool, resident, segments};

use crate::client::{
    config, io,
    manifold::{channel::Port, error, settings},
    session,
    state::plan,
};

mod active;
mod phase;

pub(in crate::client::manifold) use active::Active;
pub(in crate::client::manifold) use phase::Phase;

#[doc(hidden)]
pub enum Pending<'d> {
    Owner(Shared<resident::State<'d>>),
    Resume,
}

pub(in crate::client::manifold) struct State<'d, ID: Identity> {
    protocol: plan::Plan,
    phase: Phase<'d, ID>,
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
        })
    }

    pub(in crate::client::manifold) fn connect(
        &mut self,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
        seed: &random::Seed,
    ) -> Result<(), close::Reason> {
        self.phase.connect(lifetime, ready, self.protocol, seed)
    }

    pub(in crate::client::manifold) fn drain(
        &mut self,
        requests: &mut request::Requests<
            '_,
            '_,
            'd,
            Either<pool::Cursor, pair::Source<segments::raw::Data<'d, (), Infallible>>>,
            ID,
        >,
        waiters: &table::Table<'d>,
    ) {
        let conn = requests.connection();
        let Some(active) = self.phase.get_mut(conn) else {
            return;
        };
        let failure = loop {
            let Some(prefix) = self.prefixes.cursor() else {
                return;
            };
            match active.session.flush(prefix, requests, waiters) {
                Ok(io::Flush::Written) => {}
                Ok(io::Flush::Exhausted) => {
                    active.ready.wake();
                    return;
                }
                Ok(io::Flush::Saturated | io::Flush::Empty) => return,
                Err(failure) => break failure,
            }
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

    pub(in crate::client::manifold) fn get_mut(
        &mut self,
        conn: conn::Id<'d, ID>,
    ) -> Option<&mut session::State<'d>> {
        Some(&mut self.phase.get_mut(conn)?.session)
    }
}

impl<'d, ID: Identity> ops::Deref for State<'d, ID> {
    type Target = Phase<'d, ID>;

    fn deref(&self) -> &Self::Target {
        &self.phase
    }
}

impl<'d, ID: Identity> ops::DerefMut for State<'d, ID> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.phase
    }
}
impl<'d> Pending<'d> {
    pub(in crate::client::manifold) fn resume<ID: Identity>(
        pending: &mut flow::Pending<Self>,
        port: &Port<'d, ID>,
        conn: conn::Id<'d, ID>,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let shared = &port.shared;
        let state = driver.state_token().borrow_mut(&shared.state);
        port.shared.drain(state);
        let item = match pending {
            flow::Pending::Ready(item) | flow::Pending::Blocked(item) => item,
            _ => return,
        };
        if let Some(active) = state.phase.get_mut(conn) {
            let output = active.has_output();
            let result = match item {
                Self::Owner(_) => active
                    .session
                    .ingest(item, &shared.completion_waiters),
                Self::Resume => active.session.resume(&shared.completion_waiters),
            };
            if !output && active.has_output() {
                active.wake();
            }
            match result {
                Ok(()) => {
                    if matches!(item, Self::Owner(_)) || active.session.ingress.pending.is_some() {
                        pending.block();
                    } else if active.session.ingress.closed
                        && active.session.calls.responses().next().is_none()
                    {
                        *pending = flow::Pending::default();
                        close.request(close::Directive::reconnect(close::Reason::Remote));
                    } else {
                        *pending = flow::Pending::default();
                    }
                }
                Err(status) => {
                    *pending = flow::Pending::default();
                    state.fail(conn, error::Error::Protocol(status));
                    close.request(close::Directive::reconnect(close::Reason::Protocol));
                }
            }
        } else {
            *pending = flow::Pending::default();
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
