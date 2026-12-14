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
use o3::depot::{array::Index, map::keyed::exact};
use sark_core::{
    body::credit,
    http::field::metadata::section::rules,
    life,
    manifold::{
        schedule::{ControlTurn, LANES},
        server::drain::{Events, Progress},
        task::entry::{Detached, Ready, Record as _},
    },
};
use std::{ops::ControlFlow, task::Poll};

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

    fn is_ready<F: rules::Policy>(
        book: &Requests<'d, R>,
        native: &mut Connection<'d, F>,
        limit: usize,
    ) -> bool {
        book.rows.inspect(|rows| {
            (Self::GUARDED
                && !rows.is_vacant(Index::at::<ADMISSION_LANE>())
                && guard::can_write(native, limit))
                || !rows.is_vacant(Index::at::<BUILD_LANE>())
                || native.has_event()
                || rows.has_runnable()
        })
    }

    fn advance<O: credit::Origin, X, const MIXED: bool>(
        &mut self,
        session: &mut events::Session<'_, '_, '_, '_, '_, 'd, ID, R, O, X>,
        native: &mut Connection<'d, X::Fields>,
        driver: &mut Local<'d>,
        runnable: bool,
        progress: &mut Progress,
    ) -> ControlFlow<()>
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let events::Session { book, router, turn } = session;
        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let mut scan = *self;
        'work: loop {
            let build = !book.requests.is_vacant(Index::at::<BUILD_LANE>());
            let task = router.core.as_ref().has_work(scope);
            let input = runnable || native.has_event() || native.is_blocked();
            let admit = Self::GUARDED
                && !book.requests.is_vacant(Index::at::<ADMISSION_LANE>())
                && guard::can_write(native, turn.limits.max_outbound_bytes);
            for _ in 0..Self::SLOTS {
                let plane = scan.take();
                let ready = match plane {
                    Guarded::Admission => admit,
                    Guarded::Build => build,
                    Guarded::Task => task,
                    Guarded::Ingress => input,
                    Guarded::Egress => book.requests.has_runnable(),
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
                    return ControlFlow::Break(());
                }
                let rearm = match plane {
                    Guarded::Admission => {
                        router
                            .lane::<_, _, _, WORK_LANES, ADMISSION_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Build => {
                        router.lane::<_, _, _, WORK_LANES, BUILD_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Task => {
                        let (ran, emitted) = router.core.as_mut().drive_tasks(
                            turn,
                            native,
                            book,
                            router.registry,
                            router.index,
                            driver,
                        );
                        if emitted {
                            if !MIXED {
                                book.flow_wakes(native);
                            }
                            router.pump::<_, _, _, WORK_LANES, true, true>(book, native, turn);
                        }
                        progress.merge(ran);
                        if ran.is_exhausted() {
                            *self = scan;
                            return ControlFlow::Break(());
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
                        return ControlFlow::Continue(());
                    }
                    Guarded::Egress => {
                        if !MIXED {
                            book.flow_wakes(native);
                        }
                        let report = if !native.is_blocked() && (build || task || input || admit) {
                            router.pump::<_, _, _, WORK_LANES, true, true>(book, native, turn)
                        } else {
                            router.pump::<_, _, _, WORK_LANES, false, true>(book, native, turn)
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
            return ControlFlow::Break(());
        }
    }

    fn ingress<'s, 'w, O: credit::Origin, W, X>(
        &mut self,
        session: &mut events::Session<'_, '_, '_, '_, '_, 'd, ID, R, O, X>,
        mut input: input::Ingress<
            '_,
            's,
            'w,
            'd,
            ID,
            impl app::Spec<'d, ID, Fields = R::Plan, Evidence = event::Retirement>,
            W,
        >,
        driver: &mut Local<'d>,
    ) -> Result<Progress, Error>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Fields = R::Plan, Evidence = event::Retirement>,
    {
        let mut progress = Progress::default();
        let mut parsed = Ok(Poll::Ready(()));
        loop {
            let native = input.native();
            let mut ran = Progress::default();
            let selected = self.advance::<_, _, false>(
                session,
                native,
                driver,
                !matches!(parsed, Ok(Poll::Pending)),
                &mut ran,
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
            if selected.is_break() {
                return Ok(progress);
            }
            let mut events = Events::new(session.turn.work);
            parsed = Ok(Poll::Ready(()));
            let _ = events::drain::<ID, W, X, _>(&mut input, &mut events, session, &mut parsed)?;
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
    queue: impl Ready<server::Target<'d, ID>>,
    owner: conn::Id<'d, ID>,
    requeue: bool,
) -> Flow {
    queue.flow(owner::Scope::Exact(owner::Owner::from(owner)), requeue)
}

pub(in crate::server::task) fn pending<'d, ID, M, T>(
    selected: impl Detached<Target = server::Target<'d, ID>>,
    requeue: bool,
    index: &exact::Table<crate::Key, T>,
    owner: conn::Id<'d, ID>,
    mode: &mut M,
) -> (Flow, ControlTurn<crate::conn::DataBlock>)
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, crate::Key>,
{
    let mut entry = selected.resume(requeue);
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
