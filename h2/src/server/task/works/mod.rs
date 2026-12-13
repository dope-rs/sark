pub mod events;
mod router;
pub use router::Router;

use crate::{
    conn::{Error, event},
    server::{
        self, app,
        lane::Plan,
        runtime::input,
        task::{self, Connection, WORK_LANES, input::guard, run},
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{app::step::Flow, ready::node::owner},
    },
    manifold::network::{listener::conn, wire},
};
use dope_fiber::task::{
    context,
    storage::fixed::schedule::{queue, ready::owned},
};
use o3::depot::{array::Index, map::keyed::exact};
use sark_core::{
    life,
    manifold::{
        schedule::{ControlTurn, LANES},
        server::drain::{Events, Progress},
    },
};
use sark_http::field::metadata::section::rules;
use std::task::Poll;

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

pub const BUILD_LANE: usize = LANES;
pub const ADMISSION_LANE: usize = BUILD_LANE + 1;

const _: () = assert!(std::mem::size_of::<PlainGraph>() == 1);
const _: () = assert!(std::mem::size_of::<GuardedGraph>() == 1);

type Requests<'d, R> = run::Requests<'d, R, WORK_LANES>;

pub trait Schedule<'d, ID: Identity + 'd, R: run::Worker<'d, ID>>: Copy + Default {
    const GUARDED: bool;
    const SLOTS: usize;

    fn take(&mut self) -> Guarded;

    fn can_admit<F: rules::Policy>(
        book: &Requests<'d, R>,
        native: &mut Connection<'d, F>,
        maximum: usize,
    ) -> bool {
        !book.is_vacant(Index::at::<ADMISSION_LANE>()) && guard::can_write(native, maximum)
    }

    fn batch<X, const MIXED: bool>(
        book: &mut Requests<'d, R>,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        native: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
    ) -> Progress
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let (progress, emitted) = book.enter(|book| {
            router.core.as_mut().drive_tasks(
                turn,
                native,
                book,
                router.registry,
                router.index,
                driver,
            )
        });
        if emitted {
            if !MIXED {
                book.flow_wakes(native);
            }
            router.pump::<_, _, WORK_LANES, true, true>(book, native, turn);
        }
        progress
    }

    fn is_ready<F: rules::Policy>(
        book: &Requests<'d, R>,
        native: &mut Connection<'d, F>,
        limit: usize,
    ) -> bool {
        (Self::GUARDED && Self::can_admit(book, native, limit))
            || !book.is_vacant(Index::at::<BUILD_LANE>())
            || native.has_event()
            || book.has_runnable()
    }

    fn admit<X, const MIXED: bool>(
        &mut self,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        book: &mut Requests<'d, R>,
        native: &mut Connection<'d, X::Fields>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
        runnable: bool,
    ) -> (run::Outcome, Progress)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let mut progress = Progress::default();

        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let mut scan = *self;
        'work: loop {
            let build = !book.is_vacant(Index::at::<BUILD_LANE>());
            let task = router.core.as_ref().has_work(scope);
            let input = runnable || native.has_event() || native.is_blocked();
            for _ in 0..Self::SLOTS {
                let plane = scan.take();
                let ready = match plane {
                    Guarded::Admission => {
                        Self::can_admit(book, native, turn.limits.max_outbound_bytes)
                    }
                    Guarded::Build => build,
                    Guarded::Task => task,
                    Guarded::Ingress => input,
                    Guarded::Egress => book.has_runnable(),
                };
                if !ready {
                    continue;
                }
                let budget = if matches!(plane, Guarded::Admission | Guarded::Build) {
                    turn.work.permit().is_some()
                } else {
                    turn.work.remaining() != 0
                };
                if !budget {
                    progress.exhaust();
                    return (run::Outcome::Idle, progress);
                }
                let rearm = match plane {
                    Guarded::Admission => {
                        router.lane::<_, _, WORK_LANES, ADMISSION_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Build => {
                        router.lane::<_, _, WORK_LANES, BUILD_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Task => {
                        let ran = Self::batch::<_, MIXED>(book, router, native, turn, driver);
                        progress.merge(ran);
                        if ran.is_exhausted() {
                            *self = scan;
                            return (run::Outcome::Idle, progress);
                        }
                        if native.is_blocked() {
                            turn.wake.wake();
                        }
                        if !ran.has_drained() {
                            continue;
                        }
                        true
                    }
                    Guarded::Ingress => {
                        *self = scan;
                        return (run::Outcome::Ingress, progress);
                    }
                    Guarded::Egress => {
                        if !MIXED {
                            book.flow_wakes(native);
                        }
                        let report = if !native.is_blocked()
                            && (build
                                || task
                                || input
                                || (Self::GUARDED
                                    && Self::can_admit(
                                        book,
                                        native,
                                        turn.limits.max_outbound_bytes,
                                    ))) {
                            router.pump::<_, _, WORK_LANES, true, true>(book, native, turn)
                        } else {
                            router.pump::<_, _, WORK_LANES, false, true>(book, native, turn)
                        };
                        if report.turns == 0 {
                            continue;
                        }
                        progress.record();
                        task || report.completed != 0
                    }
                };
                *self = scan;
                if rearm {
                    router.core.as_mut().wake(scope);
                }
                continue 'work;
            }
            return (run::Outcome::Idle, progress);
        }
    }

    fn ingress<'s, 'w, W, X>(
        &mut self,
        book: &mut Requests<'d, R>,
        mut input: input::Ingress<
            '_,
            's,
            'w,
            'd,
            ID,
            impl app::Spec<
                'd,
                ID,
                Fields = R::Plan,
                Evidence = event::Retirement,
                State = (Requests<'d, R>, R::Index, ()),
                Work = Self,
            >,
            W,
        >,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
    ) -> Result<Progress, Error>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Fields = R::Plan, Evidence = event::Retirement>,
    {
        use crate::server::task::works::events::Routes as _;

        let mut progress = Progress::default();
        let mut parsed = Ok(Poll::Ready(()));
        loop {
            let native = input.native();
            let (selected, ran) = self.admit::<_, false>(
                router,
                book,
                native,
                turn,
                driver,
                !matches!(parsed, Ok(Poll::Pending)),
            );
            progress.merge(ran);
            if let Err(cause) = parsed {
                if ran.is_exhausted() && native.is_blocked() {
                    return Ok(progress);
                }
                if ran.is_exhausted() || !ran.has_drained() {
                    return Err(cause);
                }
            }
            if matches!(selected, run::Outcome::Idle) {
                return Ok(progress);
            }
            let mut events = Events::new(turn.work);
            parsed = Ok(Poll::Ready(()));
            loop {
                let Some(ready) = input.next_event(&mut parsed) else {
                    match parsed {
                        Err(cause) if !cause.is_pressure() => return Err(cause),
                        _ => break,
                    }
                };
                if ().receive(ready, &mut events, book, router, turn)?.is_break() {
                    break;
                }
            }
            progress.merge(events.finish());
            if progress.is_exhausted() {
                return Ok(progress);
            }
        }
    }
}

impl<'d, ID: Identity + 'd, R: run::Worker<'d, ID>> Schedule<'d, ID, R> for PlainGraph {
    const GUARDED: bool = false;
    const SLOTS: usize = PlainGraph::SLOTS;

    fn take(&mut self) -> Guarded {
        match PlainGraph::take(self) {
            Plain::Build => Guarded::Build,
            Plain::Task => Guarded::Task,
            Plain::Ingress => Guarded::Ingress,
            Plain::Egress => Guarded::Egress,
        }
    }
}

impl<'d, ID: Identity + 'd, R: run::Worker<'d, ID>> Schedule<'d, ID, R> for GuardedGraph {
    const GUARDED: bool = true;
    const SLOTS: usize = GuardedGraph::SLOTS;

    fn take(&mut self) -> Guarded {
        GuardedGraph::take(self)
    }
}

pub(in crate::server::task) fn queued_flow<'d, ID: Identity + 'd>(
    queue: owned::Queue<'_, 'd, server::Target<'d, ID>>,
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

pub(in crate::server::task) fn pending<'d, ID, M, Flat, T>(
    selected: task::Dequeued<'_, 'd, Flat, server::Target<'d, ID>>,
    requeue: context::Requeue,
    index: &exact::Table<crate::Key, T>,
    owner: conn::Id<'d, ID>,
    mode: &mut M,
) -> (Flow, ControlTurn<crate::conn::DataBlock>)
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, crate::Key>,
{
    let selected = selected.into_parts().0;
    let requeue = requeue == context::Requeue::Requested;
    let mut entry = if requeue {
        selected.enqueue()
    } else {
        selected.idle()
    };
    let queue = entry.owners();
    if M::ENABLED {
        let stream = entry.target().stream();
        drop(entry);
        if index.get(stream).is_some() {
            mode.observe(life::Event::TaskPollPending(task::identify(owner, stream)));
        }
    } else {
        drop(entry);
    }
    (queued_flow(queue, owner, requeue), ControlTurn::idle())
}
