use crate::{
    FieldPlan, encode,
    protocol::section::Destination,
    server::{
        BLOCKED, Bank, Connection, Lease, OUTPUT, SEMANTIC, call,
        runtime::{
            run::Failure,
            state::{self, lanes::Kind},
        },
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{clock, ready},
    },
    manifold::network::{listener::conn::Id, wire},
};
use sark_core::manifold::{schedule, server::drain};
use sark_h2::{
    conn::event,
    server::{
        app, lane,
        runtime::input,
        task::{self, works},
    },
};
use sark_http::field::metadata::section::rules::RawSelection;
use std::{marker::PhantomData, mem::take, ops::ControlFlow, task::Poll};

mod events;
mod io;
mod row;
mod store;

pub use io::Io;
pub(in crate::server) use row::Row;
pub(in crate::server) use store::Store;

pub struct Active<'bank, 'd, G: call::raw::Application<'d>> {
    store: Option<Store<'bank, 'd, G>>,
    capacity: app::Capacity,
    lease: Lease<'bank, G>,
}

impl<'bank, 'd, G: call::raw::Application<'d>> Active<'bank, 'd, G> {
    pub(in crate::server) fn try_new(
        bank: &'bank Bank<G>,
        capacity: app::Capacity,
    ) -> Result<Self, state::Error> {
        Ok(Self {
            store: None,
            capacity,
            lease: Lease::take(bank, capacity)?,
        })
    }

    pub fn released(&mut self) {
        if let Some(store) = &mut self.store {
            store.io.egress_released = true;
        }
    }

    fn wake<I>(
        &mut self,
        book: &mut task::raw::Requests<I, 9>,
        native: &mut Connection<'d, event::Retirement, Destination>,
        parent: ready::Target<'d>,
    ) {
        match &mut self.store {
            None => Self::wake_rows([], book, native, parent),
            Some(store) => Self::wake_rows([store], book, native, parent),
        }
    }

    fn wake_rows<I, const N: usize>(
        mut stores: [&mut Store<'bank, 'd, G>; N],
        book: &mut task::raw::Requests<I, 9>,
        native: &mut Connection<'d, event::Retirement, Destination>,
        parent: ready::Target<'d>,
    ) {
        while let Some(wake) = native.poll_wake() {
            let http = book.wake(wake);
            let count = stores.first_mut().map_or(0, |store| store.rows.wake(wake));
            if count != 0 || http != 0 {
                parent.wake();
            }
        }
    }

    pub fn activity(&self) -> schedule::Quiescence {
        match &self.store {
            Some(store) if !store.is_quiescent() => schedule::Quiescence::Busy,
            _ => schedule::Quiescence::Quiet,
        }
    }

    pub fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.store.as_ref()?.deadline()
    }

    pub fn close<E: event::Evidence>(&mut self, native: &mut Connection<'d, E, impl RawSelection>) {
        let readyset = self.lease.parts().0;
        if !readyset.get::<SEMANTIC>().is_empty()
            || !readyset.get::<OUTPUT>().is_empty()
            || !readyset.get::<BLOCKED>().is_empty()
        {
            readyset.clear();
        }
        if let Some(store) = &mut self.store {
            store.close(native);
        }
    }

    /// # Safety
    /// The HTTP book, RPC state, route storage and turn belong to the admitted connection.
    pub unsafe fn drive<'s, 'w, ID, C, W, X>(
        &mut self,
        router: &mut works::Router<'_, C, C::Registry, C::Index>,
        book: &mut task::raw::Requests<C::Incoming, 9>,
        input: input::raw::Ingress<
            '_,
            's,
            'w,
            'd,
            FieldPlan<Destination>,
            event::Retirement,
            W,
            ID::Path,
        >,
        graph: &mut C::Work,
        (turn, driver): (&mut task::raw::Turn<'_, '_, 'd, X>, &mut Local<'d>),
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        ID: Identity + 'd,
        C: task::raw::Worker<'d, ID>,
        X: lane::Plan<
                'd,
                Conn = Id<'d, ID>,
                Fields = FieldPlan<Destination>,
                Evidence = event::Retirement,
            >,
        for<'value> &'value <G::Producer as Iterator>::Item: encode::raw::Payload,
    {
        use sark_h2::server::task::works::{events::raw::Routes as _, raw::Schedule as _};

        let (native, mut source) = input.into_parts();
        if matches!(egress, schedule::Egress::Released) {
            book.wake_egress();
            self.released();
        }
        self.wake(book, native, turn.wake);
        let now = turn.now;
        let mut progress = drain::Progress::default();
        let (mut selected, ran) = graph.admit::<_, true>(router, book, native, turn, driver, true);
        progress.merge(ran);
        loop {
            if matches!(selected, task::raw::Outcome::Idle) {
                return Ok(progress);
            }
            let mut parsed = Ok(Poll::Ready(()));
            let mut events = drain::Events::new(turn.work);
            'service: {
                let store = match &mut self.store {
                    Some(store) => store,
                    None => loop {
                        let Some(ready) = (unsafe {
                            input::raw::Source::next(source.as_deref_mut(), native, &mut parsed)
                        }) else {
                            match parsed {
                                Err(cause) if !cause.is_pressure() => return Err(cause.into()),
                                Err(_) => {
                                    progress.merge(events.finish());
                                    events = drain::Events::new(turn.work);
                                }
                                Ok(_) => {}
                            }
                            break 'service;
                        };
                        let route = events::Service {
                            now,
                            storage: events::Cold(&mut *self),
                            store: PhantomData,
                        };
                        match unsafe { route.receive(ready, &mut events, book, router, turn) }? {
                            ControlFlow::Continue(Some(store)) => break store,
                            ControlFlow::Continue(None) => {}
                            ControlFlow::Break(()) => break 'service,
                        }
                    },
                };
                let readyset = store.readyset;
                if store.expire(native, now, &mut events).is_break() {
                    break 'service;
                }
                let mut released = take(&mut store.io.egress_released);
                'work: loop {
                    if !released
                        && let Some(plane) = store.io.work.next(
                            readyset,
                            matches!(parsed, Ok(Poll::Ready(()))) || native.has_event(),
                        )
                    {
                        match plane {
                            Kind::Protocol => 'protocol: {
                                let Some(ready) = (unsafe {
                                    input::raw::Source::next(
                                        source.as_deref_mut(),
                                        native,
                                        &mut parsed,
                                    )
                                }) else {
                                    match parsed {
                                        Err(cause) if !cause.is_pressure() => {
                                            return Err(cause.into());
                                        }
                                        Err(_) => {
                                            progress.merge(events.finish());
                                            events = drain::Events::new(turn.work);
                                        }
                                        Ok(_) => {}
                                    }
                                    break 'protocol;
                                };
                                let route = events::Service {
                                    now,
                                    storage: &mut *store,
                                    store: PhantomData,
                                };
                                if unsafe { route.receive(ready, &mut events, book, router, turn) }?
                                    .is_break()
                                {
                                    break 'work;
                                }
                            }
                            Kind::Semantic => {
                                if store.semantic(native, &mut events).is_break() {
                                    break;
                                }
                            }
                            Kind::Output(row) => {
                                if unsafe { store.produce(native, &mut events, row) }.is_break() {
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                    Self::wake_rows([store], book, native, turn.wake);
                    store.egress(native, turn.owner, turn.report, released);
                    if !released && store.io.work.blocked(readyset).is_none() {
                        break;
                    }
                    released = false;
                }
                if native.has_event() || store.has_work(now) {
                    turn.wake.wake();
                }
            }
            let ran = events.finish();
            progress.merge(ran);
            self.wake(book, native, turn.wake);
            let advance;
            (selected, advance) = graph.admit::<_, true>(
                router,
                book,
                native,
                turn,
                driver,
                !matches!(parsed, Ok(Poll::Pending))
                    || matches!(self.activity(), schedule::Quiescence::Busy),
            );
            progress.merge(advance);
            if progress.is_exhausted() {
                return match parsed {
                    Err(cause) if !native.is_blocked() => Err(cause.into()),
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
        input: input::raw::Ingress<'_, 's, 'w, 'd, FieldPlan, event::Ignore, W, ID::Path>,
        turn: task::raw::Turn<'_, '_, 'd, X, ()>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        ID: Identity + 'd,
        X: lane::Plan<'d, Conn = Id<'d, ID>>,
        for<'value> &'value <G::Producer as Iterator>::Item: encode::raw::Payload,
    {
        let (native, mut source) = input.into_parts();
        let task::raw::Turn {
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
            let mut events = drain::Events::new(work);
            let store = match &mut self.store {
                Some(store) => store,
                None => loop {
                    let Some(ready) = (unsafe {
                        input::raw::Source::next(source.as_deref_mut(), native, &mut parsed)
                    }) else {
                        if let Err(cause) = parsed {
                            return Err(cause.into());
                        }
                        total.merge(events.finish());
                        while native.poll_wake().is_some() {}
                        return Ok(total);
                    };
                    if events.permit().is_none() {
                        total.merge(events.finish());
                        return Ok(total);
                    }
                    let route = events::Service {
                        now,
                        storage: events::Cold(&mut *self),
                        store: PhantomData,
                    };
                    if let Some(store) = route
                        .dispatch(ready, owner, report)
                        .map_err(app::Error::Application)?
                    {
                        break store;
                    }
                },
            };
            let readyset = store.readyset;
            if store.expire(native, now, &mut events).is_continue() {
                let mut released = take(&mut store.io.egress_released);
                'service: loop {
                    if !released
                        && let Some(plane) = store.io.work.next(
                            readyset,
                            matches!(parsed, Ok(Poll::Ready(()))) || native.has_event(),
                        )
                    {
                        match plane {
                            Kind::Protocol => 'protocol: {
                                let Some(ready) = (unsafe {
                                    input::raw::Source::next(
                                        source.as_deref_mut(),
                                        native,
                                        &mut parsed,
                                    )
                                }) else {
                                    match parsed {
                                        Err(cause) if !cause.is_pressure() => {
                                            return Err(cause.into());
                                        }
                                        _ => break 'protocol,
                                    }
                                };
                                if events.permit().is_none() {
                                    break 'service;
                                }
                                let route = events::Service {
                                    now,
                                    storage: &mut *store,
                                    store: PhantomData,
                                };
                                route
                                    .dispatch(ready, owner, report)
                                    .map_err(app::Error::Application)?;
                            }
                            Kind::Semantic => {
                                if store.semantic(native, &mut events).is_break() {
                                    break;
                                }
                            }
                            Kind::Output(row) => {
                                if unsafe { store.produce(native, &mut events, row) }.is_break() {
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                    while let Some(wake) = native.poll_wake() {
                        store.rows.wake(wake);
                    }
                    store.egress(native, owner, report, released);
                    if !released && store.io.work.blocked(readyset).is_none() {
                        break;
                    }
                    released = false;
                }
            }
            let progress = events.finish();
            if !progress.is_exhausted() && (native.has_event() || store.has_work(now)) {
                wake.wake();
            }
            total.merge(progress);
            match parsed {
                Err(_) if progress.has_drained() && !progress.is_exhausted() => {}
                Err(cause) => return Err(cause.into()),
                Ok(_) => return Ok(total),
            }
        }
    }
}
