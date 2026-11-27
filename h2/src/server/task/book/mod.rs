use crate::server::app as semantic;
use std::pin;

use dope::{
    core::driver::{
        route::Identity,
        schedule::{app, ready},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    alloc,
    buffer::resident,
    depot::{capacity, map::direct, queue::indexed::keyed},
};
use sark_core::{
    body::credit,
    duplex,
    life::{self, audit},
    manifold::{
        schedule,
        server::{Connection as _, Event, drain},
    },
};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    conn::{self, machine},
    server::{
        self,
        state::Transitions,
        task::{
            ingress::{self, Admission, Build, Inputs},
            response, *,
        },
    },
    stream,
};

pub(super) fn wakes<'d, ID: Identity + 'd, R, A>(
    book: &mut crate::server::task::Book<'d, ID, R>,
    connection: &mut service::Connection<'d, A>,
    parent: ready::Target<'d>,
    state: &mut service::State<'d, ID, A>,
) where
    R: crate::server::task::Application<'d, ID>,
    A: service::Select<'d, R> + semantic::Application<'d, crate::conn::event::Retirement, Id<'d, ID>>,
{
    if !A::ENABLED {
        return;
    }
    while let Some(wake) = connection.flow().poll_wake() {
        let http = book.responses.wake(wake) != 0;
        if A::wake(state, wake) || http {
            parent.wake();
        }
    }
}

pub struct Book<'d, I, D, X>
where
    I: Inputs,
    D: duplex::Session<'d>,
{
    pub(super) incoming: direct::Table<stream::Key, I>,
    pub(super) responses: schedule::Runtime<stream::Key, response::Response<'d, D, X>, conn::DataBlock>,
    pub(super) build_ready: keyed::Fifo<stream::Key, Build>,
    pub(super) admission_ready: keyed::Fifo<stream::Key, Admission>,
    pub(super) body_credit: credit::raw::Account,
}
impl<'d, I, D, X> Book<'d, I, D, X>
where
    I: Inputs,
    D: duplex::Session<'d>,
{
    pub(super) fn try_new(domain: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            incoming: direct::Table::try_new(domain)?,
            responses: schedule::Runtime::try_bounded(domain, domain)?,
            build_ready: keyed::Fifo::new(),
            admission_ready: keyed::Fifo::new(),
            body_credit: credit::raw::Account::new(),
        })
    }
}

impl<'d, I, D, X> Book<'d, I, D, X>
where
    I: Inputs,
    D: duplex::Session<'d>,
{
    pub(super) fn activation<F: rules::Policy>(
        &self,
        connection: &machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
        limits: server::Config,
    ) -> Option<conn::DataBlock> {
        let blocked = connection.output().len() >= limits.max_outbound_bytes;
        blocked.then_some(conn::DataBlock::Egress)
    }

    pub(super) fn can_admit<F: rules::Policy>(
        &self,
        connection: &mut machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
    ) -> bool {
        !self.admission_ready.is_empty() && connection.streams().headers().is_ready()
    }

    pub(super) fn pump<const ROUND: bool, ID: Identity + 'd, R, M, A>(
        &mut self,
        connection: &mut service::Connection<'d, A>,
        mut router: pin::Pin<&mut R>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<R::Task>,
        id: Id<'d, ID>,
        limits: server::Config,
        egress: schedule::Egress,
        work: app::Work<'_, 'd>,
        mode: &mut M,
        report: &mut impl semantic::Response<Id<'d, ID>>,
    ) -> schedule::Report
    where
        R: Application<'d, ID, Incoming = I, Fixed = X>
            + duplex::Application<'d, Duplex = D>,
        M: Transitions<Id<'d, ID>>,
        A: service::Select<'d, R>,
    {
        let conn = &mut *connection;
        let store = &mut self.responses;
        if !A::ENABLED {
            while let Some(wake) = conn.flow().poll_wake() {
                store.wake(wake);
            }
        }
        if matches!(egress, schedule::Egress::Released) {
            store.wake_egress();
        }
        let mut driver = response::Driver {
            tasks,
            index,
            connection_id: id,
            connection: conn,
            limits,
            work,
            mode,
            report,
        };
        let mut round = store.round::<ROUND>();
        while let Some((entry, advance)) = round.next() {
            let Some(permit) = driver.permit() else { break; };
            let class = advance.class();
            advance.record(driver.turn(
                router.as_mut(), permit, entry, class, &mut self.incoming, &mut self.body_credit,
            ));
        }
        round.finish().1
    }

    pub(super) fn close<ID: Identity + 'd, R, M: life::Mode<Id<'d, ID>, stream::Key>, F: rules::Policy>(
        &mut self,
        connection: &mut machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
        conn: Id<'d, ID>,
        mode: &mut M,
    ) where
        D: duplex::Session<'d>,
        R: Application<'d, ID, Incoming = I>,
    {
        while let Some(ready) = connection.ready() {
            if let Some(cause) = ready.rejection() {
                life::Mode::diagnostic(mode, cause);
            }
            let event = drain::Ready::take(ready);
            let write = match event {
                Event::Retired(write) => Some(write),
                Event::Reset { retired: write, .. } => write,
                _ => None,
            };
            if let Some(write) = write {
                release_retired(mode, conn, write, cause::Staging::PeerRetired);
            }
        }
        if !self.incoming.is_empty() {
            for index in 0..self.incoming.capacity() {
                let Some(stream) = self.incoming.key_at(index) else {
                    continue;
                };
                let exchange = identify(conn, stream);
                let book = &mut *self;
                let Some(occupied) = book.incoming.entry(stream) else { continue; };
                if let Err(error) = ingress::discard(
                    occupied, &mut book.build_ready, &mut book.admission_ready,
                    &mut book.body_credit, mode.body(exchange),
                ) {
                    life::Mode::diagnostic(mode, &error);
                }
                exchange.retire(mode, life::Outcome::Cancelled);
            }
        }
        let state = &mut *connection;
        if !self.responses.is_empty() {
            for index in 0..self.responses.capacity() {
                let Some(stream) = self.responses.key_at(index) else {
                    continue;
                };
                let Some(entry) = self.responses.entry(stream) else {
                    continue;
                };
                let exchange = identify(conn, stream);
                response::discard(entry.into_inner().into_owner(), state, exchange, mode, cause::Staging::Closed);
                exchange.retire(mode, life::Outcome::Cancelled);
            }
        }
        state.transfer().discard(conn, mode);
    }

    /// Projects final gauges from their stores, certifying inferred zeroes only
    /// when every canonical root is empty.
    pub(super) fn audit<F: rules::Policy>(
        &self,
        connection: &machine::Connection<'d, crate::ServerRole, F, resident::Shared<'d>>,
        tasks: usize,
        empty: bool,
    ) -> audit::Snapshot {
        let held = self.body_credit.retained();
        let req_ok =
            self.incoming.is_empty() && self.responses.is_empty() && tasks == 0 && empty;
        let res_ok = self.responses.is_empty() && connection.output().is_empty();

        audit::Snapshot::default()
            .request(
                self.incoming.len(),
                held.bytes(),
                held.chunks().into_raw() as usize,
                usize::from(!self.build_ready.is_empty()),
            )
            .owner_bytes(usize::from(!req_ok))
            .owners(usize::from(!req_ok))
            .task(tasks, tasks, 0)
            .streams(0, 0, usize::from(!empty))
            .wire_bytes(0)
            .stage_bytes(usize::from(!res_ok))
    }
}
