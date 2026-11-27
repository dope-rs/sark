use o3::base::Either;
use dope::core::driver::schedule::ready::wake::table;
use std::{mem, ops};

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready;
use dope::core::random;
use dope::manifold::client::app::request;
use dope::manifold::client::{close, conn};
use dope::manifold::client::session::{response, turns};
use dope::manifold::client::session::response::work;
use dope::manifold::service::bindings::endpoint;
use dope::manifold::network::connection::egress::pair;
use o3::buffer::{pool, resident};

use crate::{
    client::{
        config, io,
        manifold::{Driver, channel::{self, Port}, driver::MAX_CONNECTIONS, error, settings},
        session,
        state::plan,
    },
};

mod active;
mod phase;

use phase::Phase;

#[doc(hidden)]
pub enum Pending<'d> {
    Owner(resident::Shared<'d>),
    Resume,
}

pub(in crate::client::manifold) enum Progress<'d> {
    Blocked(Pending<'d>),
    Ready,
    Drained,
}

const _: () = assert!(
    mem::size_of::<Progress<'static>>() <= mem::size_of::<(Option<Pending<'static>>, bool)>()
);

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

    pub(in crate::client::manifold) fn drain<R: crate::client::receive::policies::Policy>(
        &mut self,
        requests: &mut request::Requests<
            '_,
            '_,
            'd,
            Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>,
            ID,
        >,
        done: &R,
    ) {
        let conn = requests.connection();
        let Some(active) = self.phase.get_mut(conn) else {
            return;
        };
        let failure = loop {
            let Some(prefix) = self.prefixes.cursor() else {
                return;
            };
            match active.session.flush(prefix, requests, done) {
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
    ) -> Option<&mut session::Session<'d, 'd, resident::Shared<'d>>> {
        Some(&mut self.phase.get_mut(conn)?.session)
    }

    pub(in crate::client::manifold) fn resume<R: crate::client::receive::policies::Policy>(
        &mut self,
        conn: conn::Id<'d, ID>,
        pending: response::Item<Pending<'d>>,
        done: &R,
    ) -> Result<Progress<'d>, crate::Status> {
        let Some(active) = self.phase.get_mut(conn) else {
            return Ok(Progress::Ready);
        };
        active.resume(pending, done)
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
        item: response::Item<Self>,
        port: &Port<'d, ID>,
        context: &mut turns::Context<
            '_,
            'd,
            (),
            Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>,
            ID,
        >,
    ) -> response::Settlement<Pending<'d>> {
        let conn = context.conn_id;
        let mut parts = context.parts();
        table::Table::with_source(
            channel::raw::Source { shared: &port.shared, token: parts.driver.state_token() },
            |state, scope, sink| {
                let done = (scope, sink);
                port.shared.drain(state, &done);
                let result = state.resume(conn, item, &done);
                let next = match result {
                    Ok(Progress::Blocked(pending)) => response::Settlement::Blocked(pending),
                    Ok(Progress::Ready) => response::Settlement::Ready,
                    Ok(Progress::Drained) => {
                        parts
                            .close
                            .request(close::Directive::reconnect(close::Reason::Remote));
                        response::Settlement::Ready
                    }
                    Err(status) => {
                        state.fail(conn, error::Error::Protocol(status));
                        parts
                            .close
                            .request(close::Directive::reconnect(close::Reason::Protocol));
                        response::Settlement::Ready
                    }
                };
                port.shared.wake();
                port.shared.wake_space(state);
                next
            },
        )
    }
}

impl<'life, 'd: 'life, ID: Identity>
    response::Action<'life, 'd, Port<'d, ID>, Driver, ID, MAX_CONNECTIONS> for Pending<'d>
{
    fn commit<'send, A: work::Admission>(
        item: response::Committed<Self>,
        owner: &mut endpoint::State<'life, 'd, Port<'d, ID>, Driver, ID, MAX_CONNECTIONS>,
        _: &mut A,
        context: &mut turns::Context<
            '_,
            'd,
            (),
            Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>,
            ID,
        >,
    ) -> response::Settlement<Self> {
        Self::resume(item.into_item(), owner.root(), context)
    }

    fn settle<'send, A: work::Admission>(
        item: response::Item<Self>,
        owner: &mut endpoint::State<'life, 'd, Port<'d, ID>, Driver, ID, MAX_CONNECTIONS>,
        work: &mut A,
        context: &mut turns::Context<
            '_,
            'd,
            (),
            Either<pool::Cursor, pair::Source<o3::buffer::segments::Source<'d>>>,
            ID,
        >,
    ) -> response::Settlement<Self> {
        let port = owner.root();
        if work.admit() {
            Self::resume(item, port, context)
        } else {
            response::Settlement::Yield(item.into_inner())
        }
    }
}
