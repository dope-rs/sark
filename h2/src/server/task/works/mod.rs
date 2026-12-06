pub mod events;
pub mod raw;

use crate::{
    conn::event,
    server::{
        self,
        task::{self, Connection, timers::Transitions},
    },
    stream,
};
use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app::step::Flow, ready::task::owner},
        },
        executor::task::{
            context,
            storage::fixed::schedule::{self, queue, ready::owned},
        },
    },
    manifold::network::listener::conn,
};
use o3::{
    depot::{array::Index, map::direct},
    mem::{Lease, lease},
};
use sark_core::{
    life::{self, mode::Disabled},
    manifold::{
        schedule::{ControlTurn, Report},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;
use std::pin::Pin;

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub enum Plain {
    Build,
    Task,
    Ingress,
    Egress,
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub enum Guarded {
    Admission,
    Build,
    Task,
    Ingress,
    Egress,
}

const _: () = assert!(std::mem::size_of::<PlainGraph>() == 1);
const _: () = assert!(std::mem::size_of::<GuardedGraph>() == 1);

/// The running worker and the registration authorities for this connection.
pub struct Router<'a, R, S, X> {
    pub core: Pin<&'a mut R>,
    pub registry: &'a mut S,
    pub index: &'a mut X,
}

impl<R, S, X> Router<'_, R, S, X> {
    pub(in crate::server) fn receive<'d, ID: Identity + 'd, P, const DATA: usize>(
        &mut self,
        book: &mut task::raw::Requests<R::Incoming, 7>,
        key: stream::Key,
        conn: &mut Connection<'d, impl rules::Policy, R::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, Disabled, P>,
    ) where
        R: task::raw::Select<'d, ID, 7, false, Registry = S, Index = X>,
        P: task::raw::Diagnostics<conn::Id<'d, ID>, Disabled, R::Evidence, false>,
    {
        if let Some(row) = book.requests.entry(key) {
            let control = raw::dispatch::<_, _, _, _, 7, 0, false, DATA, 1>(
                self,
                row.into_inner(),
                &mut book.body_credit,
                conn,
                turn,
                [(data, boundary)],
            );
            book.requests.account(control);
        }
    }

    pub(in crate::server) fn pump<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        const N: usize,
        const ROUND: bool,
        const TASK: bool,
    >(
        &mut self,
        book: &mut task::raw::Requests<R::Incoming, N>,
        conn: &mut Connection<'d, F, R::Evidence>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> Report
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: task::raw::Select<'d, ID, N, TASK, Registry = S, Index = X>,
    {
        let mut round = book.requests.round::<ROUND>();
        while let Some((entry, advance)) = round.next_entry() {
            if conn.protocol().queued() >= turn.limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = turn.work.permit() else {
                break;
            };
            let turn = raw::dispatch::<_, _, _, _, N, 0, TASK, 0, 0>(
                self,
                entry,
                &mut book.body_credit,
                conn,
                turn,
                [],
            );
            advance.account(turn);
        }
        round.finish().1
    }

    pub(in crate::server::task) fn lane<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        const N: usize,
        const LANE: usize,
        const TASK: bool,
    >(
        &mut self,
        book: &mut task::raw::Requests<R::Incoming, N>,
        conn: &mut Connection<'d, F, R::Evidence>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: task::raw::Select<'d, ID, N, TASK, Registry = S, Index = X>,
    {
        let Some(selected) = book.requests.front(Index::<N>::at::<LANE>()) else {
            return;
        };
        let turn = raw::dispatch::<_, _, _, _, N, LANE, TASK, 0, 0>(
            self,
            selected,
            &mut book.body_credit,
            conn,
            turn,
            [],
        );
        book.requests.account(turn);
    }
}

pub(in crate::server::task) fn queued_flow<'d, ID: Identity + 'd>(
    queue: Pin<&owned::Queue<'d, server::Target<'d, ID>>>,
    owner: conn::Id<'d, ID>,
    requeue: bool,
) -> Flow {
    if requeue
        || !matches!(
            queue.readiness(owner::Scope::Exact(owner::Owner::from(owner))),
            queue::Wake::Idle,
        )
    {
        Flow::Batch
    } else {
        Flow::Yield
    }
}

type Dequeued<'p, 'd, F, T, V> = schedule::raw::Record<'p, 'd, F, T, owned::Dequeued<'p, 'd, T>, V>;

pub(in crate::server::task) fn pending<
    'plane,
    'd,
    ID,
    M,
    Flat,
    V: schedule::raw::Variant<Flat>,
    T,
>(
    mut selected: Lease<Dequeued<'plane, 'd, Flat, server::Target<'d, ID>, V>, lease::Open>,
    requeue: context::Requeue,
    index: &direct::Table<stream::Key, T>,
    owner: conn::Id<'d, ID>,
    mode: &mut M,
) -> (Flow, ControlTurn<crate::conn::DataBlock>)
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key>,
{
    let queue = selected.parts_mut().0.owners();
    let mut entry = if requeue == context::Requeue::Requested {
        selected.into_parts().0.enqueue()
    } else {
        selected.into_parts().0.idle()
    };
    let target = *entry.target();
    drop(entry);
    if M::ENABLED && index.get(target.stream()).is_some() {
        mode.observe(life::Event::TaskPollPending(task::identify(
            owner,
            target.stream(),
        )));
    }
    (
        queued_flow(queue, owner, requeue == context::Requeue::Requested),
        ControlTurn::idle(),
    )
}
