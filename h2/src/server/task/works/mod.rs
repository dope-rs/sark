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

pub(in crate::server) fn receive<
    'd,
    ID: Identity + 'd,
    F,
    M,
    P,
    R,
    const N: usize,
    const DATA: usize,
    const TASK: bool,
>(
    selected: Entry<'_, stream::Key, R::Incoming, N>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, F, R::Evidence>,
    data: [event::raw::DataPayload<'d>; DATA],
    boundary: Boundary,
    mut router: Pin<&mut R>,
    registry: &mut R::Registry,
    index: &mut R::Index,
    limits: &server::Config,
    turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> ControlTurn<crate::conn::DataBlock>
where
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
    R: task::raw::Select<'d, ID, N, TASK>,
{
    account.scope(|mut ledger| {
        let mut selected = mem::ManuallyDrop::new(selected);
        let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
        R::data(
            router.as_mut(),
            input,
            &mut ledger,
            unsafe { protocol.as_mut_ptr().as_mut() },
            data,
            boundary,
            registry,
            index,
            limits,
            turn,
        )
    })
}

pub(in crate::server) fn pump<
    'd,
    ID: Identity + 'd,
    F,
    M,
    P,
    R,
    const N: usize,
    const ROUND: bool,
    const TASK: bool,
>(
    book: &mut task::raw::Requests<R::Incoming, N>,
    conn: &mut Connection<'d, F, R::Evidence>,
    mut router: Pin<&mut R>,
    registry: &mut R::Registry,
    index: &mut R::Index,
    limits: &server::Config,
    turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) -> Report
where
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
    R: task::raw::Select<'d, ID, N, TASK>,
{
    let mut round = book.requests.round::<ROUND>();
    while let Some((entry, advance)) = round.next() {
        if conn.queued() >= limits.max_outbound_bytes {
            break;
        }
        let Some(_permit) = turn.work.permit() else {
            break;
        };
        let turn = book.body_credit.scope(|mut ledger| {
            let mut entry = mem::ManuallyDrop::new(entry);
            let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
            unsafe {
                R::select::<_, _, _, _, 0>(
                    router.as_mut(),
                    input,
                    &mut ledger,
                    protocol.as_mut_ptr().as_mut(),
                    registry,
                    index,
                    limits,
                    turn,
                )
            }
        });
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
    R,
    const N: usize,
    const LANE: usize,
    const TASK: bool,
>(
    book: &mut task::raw::Requests<R::Incoming, N>,
    conn: &mut Connection<'d, F, R::Evidence>,
    mut router: Pin<&mut R>,
    registry: &mut R::Registry,
    index: &mut R::Index,
    limits: &server::Config,
    turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
) where
    F: rules::Policy,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
    R: task::raw::Select<'d, ID, N, TASK>,
{
    let Some(selected) = book.requests.front(Index::<N>::at::<LANE>()) else {
        return;
    };
    let turn = book.body_credit.scope(|mut ledger| {
        let mut selected = mem::ManuallyDrop::new(selected);
        let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let mut protocol = unsafe { ledger.bind_mut(&mut *conn) };
        unsafe {
            R::select::<_, _, _, _, LANE>(
                router.as_mut(),
                input,
                &mut ledger,
                protocol.as_mut_ptr().as_mut(),
                registry,
                index,
                limits,
                turn,
            )
        }
    });
    book.requests.account(turn);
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
    mut selected: Lease<
        schedule::raw::Record<
            'plane,
            'd,
            Flat,
            server::Target<'d, ID>,
            owned::Dequeued<'plane, 'd, server::Target<'d, ID>>,
            V,
        >,
        lease::Open,
    >,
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
