use crate::{
    conn::{DataBlock, Error, event},
    server::{
        app::Response,
        runtime::input,
        task::{self, Connection, input::guard, timers::Transitions, works},
    },
    stream,
};
use dope::{
    core::driver::{Local, route::Identity, schedule::ready::task::owner},
    manifold::network::{listener::conn, wire},
};
use o3::depot::{array::Index, queue::indexed::lanes::entry};
use sark_core::{
    body::credit,
    life::{self, exchange},
    manifold::{
        schedule::ControlTurn,
        server::drain::{Events, Progress},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;
use std::{mem::ManuallyDrop, task::Poll};

pub(super) fn dispatch<
    'd,
    ID: Identity + 'd,
    R,
    M,
    P,
    const N: usize,
    const LANE: usize,
    const TASK: bool,
    const DATA: usize,
    const EVENTS: usize,
>(
    router: &mut works::Router<'_, R, R::Registry, R::Index>,
    selected: entry::raw::Slot<'_, stream::Key, R::Incoming, N, true>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, impl rules::Policy, R::Evidence>,
    turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    received: [([event::raw::DataPayload<'d>; DATA], Boundary); EVENTS],
) -> ControlTurn<DataBlock>
where
    R: task::raw::Select<'d, ID, N, TASK>,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: task::raw::Diagnostics<conn::Id<'d, ID>, M, R::Evidence, TASK>,
{
    const { assert!(EVENTS <= 1) };
    account.scope(|mut ledger| {
        let mut selected = ManuallyDrop::new(selected);
        // SAFETY: the request book owns this row and its account; the slot takes the sole destructor.
        let row = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
        let input = task::raw::Input {
            row,
            ledger: &mut ledger,
            native: conn,
            turn,
        };
        match received.into_iter().next() {
            Some((data, boundary)) => R::data(router, input, data, boundary),
            // SAFETY: the round selected an output row, or front selected LANE directly.
            None => unsafe { R::select::<_, _, _, _, LANE>(router, input) },
        }
    })
}

pub trait Schedule<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>>: Copy + Default {
    const GUARDED: bool;
    const SLOTS: usize;

    fn take(&mut self) -> works::Guarded;

    fn can_admit<F: rules::Policy>(
        book: &task::raw::Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        maximum: usize,
    ) -> bool {
        !book.requests.is_vacant(Index::<9>::at::<8>()) && guard::can_write(native, maximum)
    }

    fn batch<F, M, P, const MIXED: bool>(
        book: &mut task::raw::Requests<R::Incoming, 9>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        native: &mut Connection<'d, F>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
    ) -> Progress
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let (progress, emitted) = router.core.as_mut().drive_tasks(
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
            router.pump::<_, _, _, _, 9, true, true>(book, native, turn);
        }
        progress
    }

    fn is_ready<F: rules::Policy>(
        book: &task::raw::Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        limit: usize,
    ) -> bool {
        (Self::GUARDED && Self::can_admit(book, native, limit))
            || !book.requests.is_vacant(Index::<9>::at::<7>())
            || native.has_event()
            || book.requests.has_runnable()
    }

    fn admit<F, M, P, const MIXED: bool>(
        &mut self,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
        runnable: bool,
    ) -> (task::raw::Outcome, Progress)
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        use works::Guarded;
        let mut progress = Progress::default();

        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let mut scan = *self;
        'work: loop {
            let build = !book.requests.is_vacant(Index::<9>::at::<7>());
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
                    turn.wake.wake();
                    return (task::raw::Outcome::Idle, progress);
                }
                let rearm = match plane {
                    Guarded::Admission => {
                        router.lane::<_, _, _, _, 9, 8, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Build => {
                        router.lane::<_, _, _, _, 9, 7, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Task => {
                        let ran = Self::batch::<_, _, _, MIXED>(book, router, native, turn, driver);
                        if ran.is_exhausted() || native.is_blocked() {
                            turn.wake.wake();
                        }
                        progress.merge(ran);
                        if ran.is_exhausted() {
                            *self = scan;
                            return (task::raw::Outcome::Idle, progress);
                        }
                        if !ran.has_drained() {
                            continue;
                        }
                        true
                    }
                    Guarded::Ingress => {
                        *self = scan;
                        return (task::raw::Outcome::Ingress, progress);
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
                            router.pump::<_, _, _, _, 9, true, true>(book, native, turn)
                        } else {
                            router.pump::<_, _, _, _, 9, false, true>(book, native, turn)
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
            return (task::raw::Outcome::Idle, progress);
        }
    }

    /// # Safety
    /// The request book, route storage, execution turn and admitted input belong to this connection.
    unsafe fn ingress<'s, 'w, W, M, P>(
        &mut self,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        input: input::raw::Ingress<'_, 's, 'w, 'd, R::Plan, event::Retirement, W>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
    ) -> Result<Progress, Error>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        use crate::server::task::works::events::raw::Routes as _;

        let (native, mut source) = input.into_parts();
        let mut progress = Progress::default();
        let mut parsed = Ok(Poll::Ready(()));
        loop {
            let (selected, ran) = self.admit::<_, _, _, false>(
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
            if matches!(selected, task::raw::Outcome::Idle) {
                return Ok(progress);
            }
            let mut events = Events::new(turn.work);
            parsed = Ok(Poll::Ready(()));
            loop {
                let Some(ready) = (unsafe {
                    input::raw::Source::next(source.as_deref_mut(), native, &mut parsed)
                }) else {
                    match parsed {
                        Err(cause) if !cause.is_pressure() => return Err(cause),
                        _ => break,
                    }
                };
                if unsafe { ().receive(ready, &mut events, book, router, turn) }?.is_break() {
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

impl<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>> Schedule<'d, ID, R>
    for works::PlainGraph
{
    const GUARDED: bool = false;
    const SLOTS: usize = works::PlainGraph::SLOTS;

    fn take(&mut self) -> works::Guarded {
        match works::PlainGraph::take(self) {
            works::Plain::Build => works::Guarded::Build,
            works::Plain::Task => works::Guarded::Task,
            works::Plain::Ingress => works::Guarded::Ingress,
            works::Plain::Egress => works::Guarded::Egress,
        }
    }
}

impl<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>> Schedule<'d, ID, R>
    for works::GuardedGraph
{
    const GUARDED: bool = true;
    const SLOTS: usize = works::GuardedGraph::SLOTS;

    fn take(&mut self) -> works::Guarded {
        works::GuardedGraph::take(self)
    }
}
