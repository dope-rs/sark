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
use o3::depot::{array::Index, map::direct};
use sark_core::{
    body::credit,
    life,
    manifold::{
        schedule::{ControlTurn, Entry, Report},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;
use std::{mem, pin::Pin};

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
    pub(in crate::server) fn receive<
        'd,
        ID: Identity + 'd,
        F,
        M,
        P,
        const N: usize,
        const DATA: usize,
        const TASK: bool,
    >(
        &mut self,
        selected: Entry<'_, stream::Key, R::Incoming, N>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, R::Evidence>,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: task::raw::Select<'d, ID, N, TASK, Registry = S, Index = X>,
    {
        account.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let row = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let input = task::raw::Input {
                row,
                ledger: &mut ledger,
                native: conn,
                turn,
            };
            R::data(self, input, data, boundary)
        })
    }

    fn select<'d, ID: Identity + 'd, F, M, P, const N: usize, const LANE: usize, const TASK: bool>(
        &mut self,
        selected: Entry<'_, stream::Key, R::Incoming, N>,
        account: &mut credit::raw::Account,
        conn: &mut Connection<'d, F, R::Evidence>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
        R: task::raw::Select<'d, ID, N, TASK, Registry = S, Index = X>,
    {
        account.scope(|mut ledger| {
            let mut selected = mem::ManuallyDrop::new(selected);
            let row = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let input = task::raw::Input {
                row,
                ledger: &mut ledger,
                native: conn,
                turn,
            };
            unsafe { R::select::<_, _, _, _, LANE>(self, input) }
        })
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
            if conn.queued() >= turn.limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = turn.work.permit() else {
                break;
            };
            let turn =
                self.select::<_, _, _, _, N, 0, TASK>(entry, &mut book.body_credit, conn, turn);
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
        let turn =
            self.select::<_, _, _, _, N, LANE, TASK>(selected, &mut book.body_credit, conn, turn);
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

pub(in crate::server::task) fn pending<
    'plane,
    'd,
    ID,
    M,
    Flat,
    V: schedule::raw::Variant<Flat>,
    T,
>(
    mut selected: task::raw::Dequeued<'plane, 'd, Flat, ID, V>,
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
