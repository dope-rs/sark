use crate::{
    conn::Error,
    server::{
        self,
        app::Response,
        runtime::input,
        task::{self, Connection, timers::Transitions, works},
    },
    stream,
};
use dope::{
    core::driver::{Local, route::Identity, schedule::ready::task::owner},
    manifold::network::{listener::conn, wire},
};
use o3::depot::array::Index;
use sark_core::{
    life::{self, exchange},
    manifold::server::drain::{Events, Progress},
};
use sark_http::field::metadata::section::rules;
use std::{pin::Pin, task::Poll};

pub trait Schedule<'d, ID: Identity + 'd, R: task::raw::Worker<'d, ID>>: Copy + Default {
    const GUARDED: bool;
    const SLOTS: usize;

    fn take(&mut self) -> works::Guarded;

    fn can_admit<F: rules::Policy>(
        book: &task::raw::Requests<R::Incoming, 9>,
        native: &mut Connection<'d, F>,
        maximum: usize,
    ) -> bool {
        !book.requests.is_vacant(Index::<9>::at::<8>())
            && native.queued() < maximum
            && native.streams().headers().is_ready()
    }

    fn batch<F, M, P, const MIXED: bool>(
        book: &mut task::raw::Requests<R::Incoming, 9>,
        mut core: Pin<&mut R>,
        native: &mut Connection<'d, F>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
    ) -> Progress
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let (progress, emitted) = core
            .as_mut()
            .drive_tasks(turn, native, book, registry, index, limits, driver);
        if emitted {
            if !MIXED {
                book.flow_wakes(native);
            }
            works::pump::<_, _, _, _, _, 9, true, true>(
                book, native, core, registry, index, limits, turn,
            );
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
        mut core: Pin<&mut R>,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        native: &mut Connection<'d, F>,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
        driver: &mut Local<'d>,
        runnable: bool,
        progress: &mut Progress,
    ) -> task::raw::Outcome
    where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        use works::Guarded;

        if !MIXED {
            book.flow_wakes(native);
        }
        let scope = owner::Scope::Exact(owner::Owner::from(turn.owner));
        let mut scan = *self;
        'work: loop {
            let build = !book.requests.is_vacant(Index::<9>::at::<7>());
            let task = core.as_ref().has_work(scope);
            let input = runnable || native.has_event() || native.is_blocked();
            for _ in 0..Self::SLOTS {
                let plane = scan.take();
                let ready = match plane {
                    Guarded::Admission => Self::can_admit(book, native, limits.max_outbound_bytes),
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
                    return task::raw::Outcome::Idle;
                }
                let rearm = match plane {
                    Guarded::Admission => {
                        works::lane::<_, _, _, _, _, 9, 8, true>(
                            book,
                            native,
                            core.as_mut(),
                            registry,
                            index,
                            limits,
                            turn,
                        );
                        progress.record();
                        true
                    }
                    Guarded::Build => {
                        works::lane::<_, _, _, _, _, 9, 7, true>(
                            book,
                            native,
                            core.as_mut(),
                            registry,
                            index,
                            limits,
                            turn,
                        );
                        progress.record();
                        true
                    }
                    Guarded::Task => {
                        let ran = Self::batch::<_, _, _, MIXED>(
                            book,
                            core.as_mut(),
                            native,
                            registry,
                            index,
                            limits,
                            turn,
                            driver,
                        );
                        if ran.is_exhausted() || native.is_blocked() {
                            turn.wake.wake();
                        }
                        progress.merge(ran);
                        if ran.is_exhausted() {
                            *self = scan;
                            return task::raw::Outcome::Idle;
                        }
                        if !ran.has_drained() {
                            continue;
                        }
                        true
                    }
                    Guarded::Ingress => {
                        *self = scan;
                        return task::raw::Outcome::Ingress;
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
                                    && Self::can_admit(book, native, limits.max_outbound_bytes)))
                        {
                            works::pump::<_, _, _, _, _, 9, true, true>(
                                book,
                                native,
                                core.as_mut(),
                                registry,
                                index,
                                limits,
                                turn,
                            )
                        } else {
                            works::pump::<_, _, _, _, _, 9, false, true>(
                                book,
                                native,
                                core.as_mut(),
                                registry,
                                index,
                                limits,
                                turn,
                            )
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
                    core.as_mut().wake(scope);
                }
                continue 'work;
            }
            return task::raw::Outcome::Idle;
        }
    }

    /// # Safety
    /// Source belongs to the original native root admitted for this drive.
    unsafe fn ingress<'s, 'w, W, M, P>(
        &mut self,
        book: &mut task::raw::Requests<R::Incoming, 9>,
        native: &mut Connection<'d, R::Plan>,
        mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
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

        let mut progress = Progress::default();
        let mut parsed = Ok(Poll::Ready(()));
        loop {
            let mut ran = Progress::default();
            let selected = self.admit::<_, _, _, false>(
                core.as_mut(),
                book,
                registry,
                index,
                native,
                limits,
                turn,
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
                if unsafe {
                    ().receive(
                        ready,
                        &mut events,
                        book,
                        core.as_mut(),
                        registry,
                        index,
                        limits,
                        turn,
                    )
                }?
                .is_break()
                {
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
