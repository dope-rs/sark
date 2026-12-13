use crate::{
    FieldPlan, Key, message,
    protocol::section::Destination,
    server::{
        BLOCKED, Bank, Connection, Lease, Marked, OUTPUT, SEMANTIC, SETS, call, config,
        runtime::run::Failure,
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{app::Work, clock, ready},
    },
    manifold::network::{listener::conn::Id, wire},
};
use o3::depot::{capacity::Count, queue::pool};
use sark_core::http::field::metadata::section::rules::RawSelection;
use sark_core::{
    life::session::report::Close,
    manifold::{
        schedule::{self, seat},
        server::drain,
    },
};
use sark_h2::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::{
        app, lane,
        runtime::input,
        task::{self, run, works},
    },
};
use std::{
    marker::PhantomData,
    mem::{replace, take},
    ops::ControlFlow,
    task::Poll,
};

mod error;
mod events;
mod io;
mod lanes;
mod row;
mod store;

pub use error::Error;
pub(in crate::server) use io::Io;
use lanes::{Plane, PlaneGraph};
use row::Row;
use store::Store;

type Queues<'bank, 'd> =
    pool::Paired<'bank, event::DataPayload<'d>, message::Frame<'d>, config::Call, SETS>;
type Seats<'bank, 'd, G> = seat::Seats<
    'd,
    Key,
    call::State<'d, G>,
    conn::DataBlock,
    { schedule::LANES },
    Queues<'bank, 'd>,
>;
type Initial<'bank, 'd, G> =
    seat::Seats<'d, Key, call::State<'d, G>, conn::DataBlock, { schedule::LANES }, &'bank Marked>;

fn wake_rows<'d, G: call::Application<'d>, I: run::Family<'d>, const N: usize>(
    mut rows: [&mut Seats<'_, 'd, G>; N],
    book: &mut run::Requests<'d, I, { task::WORK_LANES }>,
    native: &mut Connection<'d, event::Retirement, Destination>,
    parent: ready::Target<'d>,
) {
    while let Some(wake) = native.poll_wake() {
        let http = book.wake(wake);
        let count = rows.first_mut().map_or(0, |rows| rows.wake(wake));
        if count != 0 || http != 0 {
            parent.wake();
        }
    }
}

enum Session<'bank, 'd, G: call::Application<'d>> {
    Cold {
        seats: Option<Initial<'bank, 'd, G>>,
        data: Count,
    },
    Open {
        seats: Seats<'bank, 'd, G>,
        io: Io<'d>,
    },
}

pub struct Active<'bank, 'd, G: call::Application<'d>> {
    session: Session<'bank, 'd, G>,
    lease: Lease<'bank, G>,
}

impl<'bank, 'd, G: call::Application<'d>> Active<'bank, 'd, G> {
    pub(in crate::server) fn try_new(
        bank: &'bank Bank<G>,
        capacity: app::Capacity,
    ) -> Result<Self, Error> {
        let (lease, issuer) = Lease::take(bank, capacity.streams())?;
        Ok(Self {
            session: Session::Cold {
                seats: Some(seat::Seats::try_new(issuer)?),
                data: Count::new(capacity.data()),
            },
            lease,
        })
    }

    fn open(&mut self) -> Result<Store<'_, 'bank, 'd, G>, Error> {
        let Session::Cold { seats, data } = &mut self.session else {
            unreachable!("cold")
        };
        let limits = self.lease.parts().1;
        let Some(initial) = seats.take() else {
            unreachable!("seats")
        };
        let paired = match initial.try_pair(*data, limits.input().messages()) {
            Ok(paired) => paired,
            Err((initial, error)) => {
                *seats = Some(initial);
                return Err(Error::Storage(error));
            }
        };
        let io = match Io::try_new(limits) {
            Ok(io) => io,
            Err(error) => {
                *seats = Some(paired.into());
                return Err(error);
            }
        };
        self.session = Session::Open { seats: paired, io };
        let Session::Open { seats, io } = &mut self.session else {
            unreachable!("open")
        };
        Ok(Store::new(seats, io, &self.lease))
    }

    pub fn released(&mut self) {
        if let Session::Open { io, .. } = &mut self.session {
            io.egress_released = true;
        }
    }

    fn wake<I: run::Family<'d>>(
        &mut self,
        book: &mut run::Requests<'d, I, { task::WORK_LANES }>,
        native: &mut Connection<'d, event::Retirement, Destination>,
        parent: ready::Target<'d>,
    ) {
        if let Session::Open { seats, .. } = &mut self.session {
            wake_rows([seats], book, native, parent);
        } else {
            wake_rows::<G, _, 0>([], book, native, parent);
        }
    }

    pub fn activity(&self, egress: schedule::Egress) -> schedule::Quiescence {
        let Session::Open { seats, io } = &self.session else {
            return schedule::Quiescence::Quiet;
        };
        let marks = self.lease.parts().0;
        if seats.rows().progress(egress) == schedule::Quiescence::Quiet
            && seats.rows().side().is_empty()
            && io.input_bytes == 0
            && io.output_messages == 0
            && io.output_bytes == 0
            && marks.is_empty(SEMANTIC)
            && marks.is_empty(OUTPUT)
            && marks.is_empty(BLOCKED)
        {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    pub fn deadline(&self) -> Option<clock::Deadline<'d>> {
        match &self.session {
            Session::Cold { .. } => None,
            Session::Open { seats, .. } => seats.deadline(),
        }
    }

    pub fn close<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        mut close: Option<&mut Close>,
    ) {
        let readyset = self.lease.parts().0;
        if !readyset.is_empty(SEMANTIC) || !readyset.is_empty(OUTPUT) || !readyset.is_empty(BLOCKED)
        {
            readyset.clear();
        }
        if let Session::Open { seats, io } = &mut self.session {
            let mut store = Store::new(seats, io, &self.lease);
            if let Some(report) = close.as_deref_mut() {
                report.exchanges = store.seats.rows().len() as u32;
            }
            store.close(native);
            if let Some(report) = close {
                report.credit = store.io.input_bytes;
            }
            if self.activity(schedule::Egress::Unchanged) == schedule::Quiescence::Busy {
                native.goaway(ErrorCode::InternalError);
            }
        }
    }

    pub fn drive<'s, 'w, ID, C, W, X>(
        &mut self,
        router: &mut works::Router<'_, C, C::Registry, C::Index>,
        book: &mut run::Requests<'d, C, { task::WORK_LANES }>,
        mut input: input::Ingress<
            '_,
            's,
            'w,
            'd,
            ID,
            impl app::Spec<
                'd,
                ID,
                Fields = FieldPlan<Destination>,
                Evidence = event::Retirement,
                State = (run::Requests<'d, C, { task::WORK_LANES }>, C::Index, Self),
                Work = C::Work,
            >,
            W,
        >,
        graph: &mut C::Work,
        (turn, driver): (&mut run::Turn<'_, '_, 'd, X>, &mut Local<'d>),
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        ID: Identity + 'd,
        C: run::Worker<'d, ID>,
        G: run::Fallback,
        X: lane::Plan<
                'd,
                Conn = Id<'d, ID>,
                Fields = FieldPlan<Destination>,
                Evidence = event::Retirement,
            >,
    {
        use sark_h2::server::task::works::Schedule as _;

        if matches!(egress, schedule::Egress::Released) {
            book.wake_egress();
            self.released();
        }
        self.wake(book, input.native(), turn.wake);
        let now = turn.now;
        let mut progress = drain::Progress::default();
        let (mut selected, ran) =
            graph.admit::<_, true>(router, book, input.native(), turn, driver, true);
        progress.merge(ran);
        loop {
            if matches!(selected, run::Outcome::Idle) {
                return Ok(progress);
            }
            let mut parsed = Ok(Poll::Ready(()));
            let ran = self.pass::<ID, X, _, _, _>(
                &mut input,
                (turn.owner, turn.work, now, turn.wake),
                events::Mixed { router, book, turn },
                &mut progress,
                &mut parsed,
            )?;
            progress.merge(ran);
            self.wake(book, input.native(), turn.wake);
            let advance;
            (selected, advance) = graph.admit::<_, true>(
                router,
                book,
                input.native(),
                turn,
                driver,
                !matches!(parsed, Ok(Poll::Pending))
                    || self.activity(schedule::Egress::Unchanged) == schedule::Quiescence::Busy,
            );
            progress.merge(advance);
            if progress.is_exhausted() {
                return match parsed {
                    Err(cause) if !input.native().is_blocked() => Err(cause.into()),
                    _ => Ok(progress),
                };
            }
            match parsed {
                Err(cause) if !ran.has_drained() && !advance.has_drained() => {
                    return Err(cause.into());
                }
                Ok(Poll::Pending) if !ran.has_drained() && !advance.has_drained() => {
                    return Ok(progress);
                }
                _ => {}
            }
        }
    }

    pub(in crate::server) fn serve<'s, 'w, ID, W, X>(
        &mut self,
        mut input: input::Ingress<'_, 's, 'w, 'd, ID, &'bank Bank<G>, W>,
        turn: run::Turn<'_, '_, 'd, X, ()>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        ID: Identity + 'd,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = FieldPlan, Evidence = event::Ignore>,
    {
        let run::Turn {
            work,
            now,
            owner,
            wake,
            report,
            ..
        } = turn;

        if matches!(egress, schedule::Egress::Released) {
            self.released();
        }
        let mut total = drain::Progress::default();
        loop {
            let mut parsed = Ok(Poll::Ready(()));
            let progress = self.pass::<ID, X, _, _, _>(
                &mut input,
                (owner, work, now, wake),
                &mut *report,
                &mut total,
                &mut parsed,
            )?;
            total.merge(progress);
            match parsed {
                Err(_) if progress.has_drained() && !progress.is_exhausted() => {}
                Err(cause) => return Err(cause.into()),
                Ok(_) => return Ok(total),
            }
        }
    }

    fn pass<'s, 'w, ID, X, W, F, P>(
        &mut self,
        input: &mut input::Ingress<
            '_,
            's,
            'w,
            'd,
            ID,
            impl app::Spec<'d, ID, Fields = FieldPlan<F>, Evidence = X::Evidence>,
            W,
        >,
        (owner, work, now, wake): (X::Conn, Work<'_, 'd>, clock::Moment<'d>, ready::Target<'d>),
        mut peer: P,
        prior: &mut drain::Progress,
        parsed: &mut Result<Poll<()>, conn::Error>,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        ID: Identity + 'd,
        W: wire::Spec + 'w,
        F: RawSelection,
        X: lane::Plan<'d, Conn = Id<'d, ID>, Fields = FieldPlan<F>>,
        P: events::Peer<'d, ID, G, X, F>,
    {
        let mut events = drain::Events::new(work);
        let mut store = match &mut self.session {
            Session::Open { seats, io } => Store::new(seats, io, &self.lease),
            Session::Cold { .. } => loop {
                let Some(ready) = input.next_event(parsed) else {
                    if let Err(cause) = parsed {
                        if !P::MIXED || !cause.is_pressure() {
                            let _ = replace(parsed, Ok(Poll::Pending))?;
                        }
                        prior.merge(events.finish());
                        return Ok(drain::Progress::default());
                    }
                    if !P::MIXED {
                        while input.native().poll_wake().is_some() {}
                    }
                    return Ok(events.finish());
                };
                let route = events::Service {
                    now,
                    storage: &mut *self,
                    store: PhantomData,
                };
                match peer.receive(route, ready, &mut events)? {
                    ControlFlow::Continue(Some(store)) => break store,
                    ControlFlow::Continue(None) => {}
                    ControlFlow::Break(()) => return Ok(events.finish()),
                }
            },
        };
        let readyset = store.readyset;
        if store.expire(input.native(), now, &mut events).is_break() {
            return Ok(events.finish());
        }
        let mut released = take(&mut store.io.egress_released);
        'service: loop {
            if !released {
                let mut scan = store.io.work.plane;
                for _ in 0..PlaneGraph::SLOTS {
                    let step = match scan.take() {
                        Plane::Protocol
                            if matches!(parsed, Ok(Poll::Ready(())))
                                || input.native().has_event() =>
                        {
                            store.io.work.plane = scan;
                            let Some(ready) = input.next_event(parsed) else {
                                if let Err(cause) = parsed {
                                    if !cause.is_pressure() {
                                        let _ = replace(parsed, Ok(Poll::Pending))?;
                                    }
                                    if P::MIXED {
                                        prior.merge(events.finish());
                                        events = drain::Events::new(work);
                                    }
                                }
                                continue 'service;
                            };
                            let route = events::Service {
                                now,
                                storage: &mut store,
                                store: PhantomData,
                            };
                            peer.receive(route, ready, &mut events)?
                        }
                        Plane::Semantic if !readyset.is_empty(SEMANTIC) => {
                            store.io.work.plane = scan;
                            store.semantic(input.native(), &mut events)
                        }
                        Plane::Output => {
                            let retry = if readyset.is_empty(OUTPUT) {
                                let Some(row) = store.io.work.blocked(readyset) else {
                                    continue;
                                };
                                Some(row)
                            } else {
                                None
                            };
                            store.io.work.plane = scan;
                            store.produce(input.native(), &mut events, retry)
                        }
                        _ => continue,
                    };
                    if step.is_break() {
                        break 'service;
                    }
                    continue 'service;
                }
            }
            peer.wake(store.seats, input.native(), wake);
            if store
                .egress(input.native(), owner, peer.report(), released)
                .is_break()
            {
                break;
            }
            released = false;
        }
        let ran = events.finish();
        if (P::MIXED || !ran.is_exhausted()) && (input.native().has_event() || store.has_work()) {
            wake.wake();
        }
        Ok(ran)
    }
}
