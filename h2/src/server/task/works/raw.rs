use crate::{
    conn::{DataBlock, Error, event},
    server::{
        lane::Plan,
        runtime::input,
        task::{
            self, Connection,
            input::guard,
            works::{self, ADMISSION_LANE, BUILD_LANE},
        },
    },
    stream,
};
use dope::{
    core::driver::{Local, route::Identity, schedule::ready::task::owner},
    manifold::network::{listener::conn, wire},
};
use o3::depot::array::Index;
use o3::depot::{map::keyed::exact::phase, queue::indexed::lanes::entry};
use sark_core::{
    body::credit,
    manifold::{
        schedule::ControlTurn,
        server::drain::{Events, Progress},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;
use std::{mem::ManuallyDrop, task::Poll};

type Book<I> = task::raw::Requests<I, 9>;

pub(super) fn dispatch<
    'd,
    ID: Identity + 'd,
    R,
    X,
    const N: usize,
    const LANE: usize,
    const TASK: bool,
    const DATA: usize,
    const EVENTS: usize,
>(
    router: &mut works::Router<'_, R, R::Registry, R::Index>,
    selected: entry::raw::Slot<'_, stream::Key, R::Incoming, N, phase::Occupied>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, X::Fields, R::Evidence>,
    turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    received: [([event::DataPayload<'d>; DATA], Boundary); EVENTS],
) -> ControlTurn<DataBlock>
where
    R: task::raw::Select<'d, ID, N, TASK>,
    X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = R::Evidence>,
    X::Report: task::raw::Diagnostics<conn::Id<'d, ID>, X::Mode, R::Evidence, TASK>,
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
            None => unsafe { R::select::<_, _, LANE>(router, input) },
        }
    })
}

pub trait Schedule<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>>: Copy + Default {
    const GUARDED: bool;
    const SLOTS: usize;

    fn take(&mut self) -> works::Guarded;

    fn can_admit<F: rules::Policy>(
        book: &Book<R::Incoming>,
        native: &mut Connection<'d, F>,
        maximum: usize,
    ) -> bool {
        !book.requests.is_vacant(Index::at::<ADMISSION_LANE>()) && guard::can_write(native, maximum)
    }

    fn batch<X, const MIXED: bool>(
        book: &mut Book<R::Incoming>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        native: &mut Connection<'d, X::Fields>,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
    ) -> Progress
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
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
            router.pump::<_, _, 9, true, true>(book, native, turn);
        }
        progress
    }

    fn is_ready<F: rules::Policy>(
        book: &Book<R::Incoming>,
        native: &mut Connection<'d, F>,
        limit: usize,
    ) -> bool {
        (Self::GUARDED && Self::can_admit(book, native, limit))
            || !book.requests.is_vacant(Index::at::<BUILD_LANE>())
            || native.has_event()
            || book.requests.has_runnable()
    }

    fn admit<X, const MIXED: bool>(
        &mut self,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        book: &mut Book<R::Incoming>,
        native: &mut Connection<'d, X::Fields>,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
        runnable: bool,
    ) -> (task::raw::Outcome, Progress)
    where
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        use works::Guarded;
        let mut progress = Progress::default();

        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let mut scan = *self;
        'work: loop {
            let build = !book.requests.is_vacant(Index::at::<BUILD_LANE>());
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
                    return (task::raw::Outcome::Idle, progress);
                }
                let rearm = match plane {
                    Guarded::Admission => {
                        router.lane::<_, _, 9, ADMISSION_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Build => {
                        router.lane::<_, _, 9, BUILD_LANE, true>(book, native, turn);
                        progress.record();
                        true
                    }
                    Guarded::Task => {
                        let ran = Self::batch::<_, MIXED>(book, router, native, turn, driver);
                        progress.merge(ran);
                        if ran.is_exhausted() {
                            *self = scan;
                            return (task::raw::Outcome::Idle, progress);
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
                            router.pump::<_, _, 9, true, true>(book, native, turn)
                        } else {
                            router.pump::<_, _, 9, false, true>(book, native, turn)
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
    unsafe fn ingress<'s, 'w, W, X>(
        &mut self,
        book: &mut Book<R::Incoming>,
        input: input::raw::Ingress<'_, 's, 'w, 'd, R::Plan, event::Retirement, W, ID::Path>,
        router: &mut works::Router<'_, R, R::Registry, R::Index>,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
        driver: &mut Local<'d>,
    ) -> Result<Progress, Error>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Fields = R::Plan, Evidence = event::Retirement>,
    {
        use crate::server::task::works::events::raw::Routes as _;

        let (native, mut source) = input.into_parts();
        let mut progress = Progress::default();
        let mut parsed = Ok(Poll::Ready(()));
        loop {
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
