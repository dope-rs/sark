use crate::server::app as semantic;
use std::{ops, pin};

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
    decode::{request, state},
    duplex::{self, input},
    life::{self, audit, exchange},
    manifold::{
        schedule,
        server::{Connection as _, Event, drain},
        stream::Boundary,
        task::app::Runtime,
    },
};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    conn::{self, event, machine},
    server::{
        self, payload,
        state::Transitions,
        task::{
            ingress::{self, entry},
            response, *,
        },
    },
    stream,
};

pub(super) fn wakes<'d, ID: Identity + 'd, R, A>(
    book: &mut crate::server::task::Book<'d, R>,
    connection: &mut service::Connection<'d, A>,
    parent: ready::Target<'d>,
    state: &mut service::State<'d, ID, A>,
) where
    R: Runtime<'d, Target = Target<'d, ID>>,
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

pub(super) struct Book<'d, P, G, B, D, X>
where
    P: request::Prepared<'d>,
    G: state::body::Flow<crate::server::state::exchange::Accepted<'d>>,
    D: duplex::Session<'d>,
{
    pub(super) incoming: direct::Table<stream::Key, entry::Entry<'d, P, G, B>>,
    pub(super) responses: schedule::Runtime<stream::Key, response::Response<'d, P, D, X>, conn::DataBlock>,
    pub(super) build_ready: keyed::Fifo<stream::Key, entry::Build>,
    pub(super) admission_ready: keyed::Fifo<stream::Key, entry::Admission>,
    pub(super) body_credit: credit::raw::Account,
}
impl<'d, P: request::Prepared<'d>, G, B, D, X> Book<'d, P, G, B, D, X>
where
    G: state::body::Flow<crate::server::state::exchange::Accepted<'d>>,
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

impl<'d, P: request::Prepared<'d>, G, B, D, X> Book<'d, P, G, B, D, X>
where
    G: state::body::Flow<crate::server::state::exchange::Accepted<'d>>,
    D: duplex::Session<'d>,
{
    pub(super) fn activation<F: rules::Policy>(
        &self,
        connection: &machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
        limits: server::Config,
    ) -> Option<conn::DataBlock> {
        let blocked = connection.output().len() >= limits.max_outbound_bytes;
        blocked.then_some(conn::DataBlock::Egress)
    }

    pub(super) fn can_admit<F: rules::Policy>(
        &self,
        connection: &mut machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    ) -> bool {
        !self.admission_ready.is_empty() && connection.streams().headers().is_ready()
    }

    pub(super) fn ready<'a, F: rules::Policy>(
        &self,
        connection: &'a mut machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    ) -> Option<machine::Ready<'a, F, resident::Shared<'d>, event::Retirement>> {
        let ready = connection.ready()?;
        if let Some(key) = ready.data_stream()
            && matches!(
                self.incoming.get(key),
                Some(entry::Entry::Streaming { link, .. }) if link.is_linked(key)
            )
        {
            return None;
        }
        Some(ready)
    }

    pub(super) fn vacant<'a, F: rules::Policy>(
        &'a mut self,
        connection: &'a mut machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
        stream: stream::Key,
    ) -> Option<slot::Slot<'a, 'd, P, F, D, X>> {
        let vacant = self.responses.vacant(stream)?;
        Some(slot::Slot {
            connection,
            response: vacant,
            body_credit: &mut self.body_credit,
        })
    }

    /// Admits an exact response owner before transferring or discarding its tail.
    /// Only an absent response returns the event for the regular ingress path.
    pub(super) fn try_push<C: Copy, M: Transitions<C>>(
        &mut self,
        exchange: exchange::Id<C, stream::Key>,
        data: event::DataPayload<resident::Shared<'d>>,
        boundary: Boundary,
        mode: &mut M,
    ) -> Result<
        ops::ControlFlow<(), event::DataPayload<resident::Shared<'d>>>,
        input::PushError<event::DataPayload<resident::Shared<'d>>, payload::Error>,
    > {
        let Some(mut entry) = self.responses.entry(exchange.stream()) else {
            return Ok(ops::ControlFlow::Continue(data));
        };
        Transitions::progress(mode, exchange);
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(exchange));
        }
        let result = match entry.get_mut() {
            response::Response::Duplex { input } => {
                let result = input.push(data, boundary);
                if result.is_ok() {
                    entry.activate(schedule::Activation::data(None));
                }
                response::Duplex::Applied(result)
            }
            value => value.push(data, boundary),
        };
        match result {
            response::Duplex::Applied(result) => result.map(|()| ops::ControlFlow::Break(())),
            response::Duplex::Other(input) => {
                // Inserting a response consumes this stream's incoming owner.
                input.discard();
                Ok(ops::ControlFlow::Break(()))
            }
        }
    }

    pub(super) fn data(&mut self) -> ingress::Data<'_, 'd, P, G, B> {
        ingress::Data::from_book(self)
    }



    pub(super) fn pump<const ROUND: bool, ID: Identity + 'd, R, M, A>(
        &mut self,
        connection: &mut service::Connection<'d, A>,
        router: pin::Pin<&mut R>,
        tasks: &mut registry::Table<'d, ID, R::Task>,
        index: &mut registry::Index,
        id: Id<'d, ID>,
        limits: server::Config,
        egress: schedule::Egress,
        work: app::Work<'_, 'd>,
        mode: &mut M,
        report: &mut impl semantic::Response<Id<'d, ID>>,
    ) -> schedule::Report
    where
        R: Runtime<
                'd,
                Prepared = P,
                Guarded<crate::server::state::exchange::Accepted<'d>> = G,
                Build = B,
                Duplex = D,
                Fixed = X,
                Target = Target<'d, ID>,
            >,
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
            router,
            tasks,
            index,
            connection_id: id,
            connection: conn,
            limits,
            work,
            mode,
            report,
        };
        match ROUND {
            true => store.drive_round(&mut driver),
            false => store.drive(&mut driver),
        }
    }

    pub(super) fn close<ID: Identity, R, M: life::Mode<Id<'d, ID>, stream::Key>, F: rules::Policy>(
        &mut self,
        connection: &mut machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
        conn: Id<'d, ID>,
        mode: &mut M,
    ) where
        D: duplex::Session<'d>,
        R: Runtime<'d, Prepared = P, Build = B, Guarded<crate::server::state::exchange::Accepted<'d>> = G>,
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
                if let Err(error) = ingress::discard::<_, _, _, R, _>(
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
        connection: &machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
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
mod slot;
