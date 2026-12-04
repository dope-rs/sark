use crate::{
    Code, metadata,
    protocol::section::Destination,
    server::{
        Connection, Lease, call, output,
        runtime::{
            run::Failure,
            state::{lanes::Kind, storage},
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
use o3::buffer;
use sark_core::{
    life,
    manifold::{schedule, server::drain},
};
use sark_h2::{
    conn::event,
    frame::numbers::ErrorCode,
    server::{
        self, app,
        runtime::input,
        task::{self, timers},
    },
    stream::Key,
};
use sark_http::field::metadata::section::rules::RawSelection;
use std::{mem::take, ops::ControlFlow, pin::Pin, ptr::NonNull, task::Poll};

mod events;
mod io;
mod store;

pub use io::Io;
pub(in crate::server) use store::Store;

pub struct Active<'bank, 'd, G, Route, P: Iterator, T = ()> {
    pub(in crate::server) storage: storage::raw::Lazy<Store<'d, Route, P, T>>,
    pub(in crate::server) active: Lease<'bank, G>,
}

impl<'d, G, Route, P: Iterator, T> Active<'_, 'd, G, Route, P, T> {
    pub fn released(&mut self) {
        if let storage::raw::Lazy::Ready(store) = &mut self.storage {
            store.io.egress_released = true;
        }
    }

    fn wake<I>(
        &mut self,
        book: &mut task::raw::Requests<I, 9>,
        native: &mut Connection<'d, event::Retirement, Destination>,
        parent: ready::Target<'d>,
    ) {
        while let Some(wake) = native.poll_wake() {
            let http = unsafe { book.parts_mut() }.0.wake(wake);
            let count = match &mut self.storage {
                storage::raw::Lazy::Cold(_) => 0,
                storage::raw::Lazy::Ready(store) => store.rows.wake(wake),
            };
            if count != 0 || http != 0 {
                parent.wake();
            }
        }
    }
}

impl<'d, G, Route, P: Iterator, T> Active<'_, 'd, G, Route, P, T>
where
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
{
    pub fn activity(&self) -> schedule::Quiescence {
        match &self.storage {
            storage::raw::Lazy::Cold(_) => schedule::Quiescence::Quiet,
            storage::raw::Lazy::Ready(store) if store.is_quiescent(&self.active.node.value) => {
                schedule::Quiescence::Quiet
            }
            storage::raw::Lazy::Ready(_) => schedule::Quiescence::Busy,
        }
    }

    pub fn deadline(&self) -> Option<clock::Deadline<'d>> {
        match &self.storage {
            storage::raw::Lazy::Cold(_) => None,
            storage::raw::Lazy::Ready(store) => store.deadline(),
        }
    }

    pub fn close<E: event::Evidence>(&mut self, native: &mut Connection<'d, E, impl RawSelection>) {
        let readyset = &self.active.node.value;
        if !readyset.get::<0>().is_empty()
            || !readyset.get::<1>().is_empty()
            || !readyset.get::<2>().is_empty()
        {
            readyset.clear();
        }
        if let storage::raw::Lazy::Ready(store) = &mut self.storage {
            for index in 0..store.rows.capacity() {
                let Some(mut entry) = store.rows.entry_at_mut(index) else {
                    continue;
                };
                let _ = native.streams().headers().discard(entry.key());
                let mut released = false;
                unsafe { store.io.clear_row(index, entry.get_mut(), &mut released) };
                entry.discard();
            }
            store.io.call_deadlines = None;
            store.io.egress_released = false;
            if !store.is_quiescent(readyset) {
                native.control().goaway(ErrorCode::InternalError);
            }
        }
    }

    /// # Safety
    /// Source and native are the same pair admitted by the enclosing drive.
    pub unsafe fn drive<'s, 'w, ID, C, W, M, D>(
        &mut self,
        mut core: Pin<&mut C>,
        book: &mut task::raw::Requests<C::Incoming, 9>,
        registry: &mut C::Registry,
        index: &mut C::Index,
        native: &mut Connection<'d, event::Retirement, Destination>,
        mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
        graph: &mut C::Work,
        http: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, D>,
        driver: &mut Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        ID: Identity + 'd,
        G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
        C: task::raw::Worker<'d, ID>,
        M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
        D: app::Diagnostic<Failure, Id<'d, ID>>,
    {
        use sark_h2::server::task::works::{events::raw::Routes as _, raw::Schedule as _};

        if matches!(egress, schedule::Egress::Released) {
            unsafe { book.parts_mut() }.0.wake_egress();
            self.released();
        }
        self.wake(book, native, turn.wake);
        let mut progress = drain::Progress::default();
        let mut ran = drain::Progress::default();
        let mut selected = graph.admit::<_, _, _, true>(
            core.as_mut(),
            book,
            registry,
            index,
            native,
            http,
            turn,
            driver,
            true,
            &mut ran,
        );
        progress.merge(ran);
        loop {
            if matches!(selected, task::raw::Outcome::Idle) {
                return Ok(progress);
            }
            let mut parsed = Ok(Poll::Ready(()));
            let now = driver.driver_ref().clock().now();
            let mut events = drain::Events::new(turn.work);
            'service: {
                let (storage, readyset, limits) = (
                    &mut self.storage,
                    &self.active.node.value,
                    &self.active.owner.limits,
                );
                let store = match storage {
                    storage::raw::Lazy::Ready(store) => store,
                    slot @ &mut storage::raw::Lazy::Cold(capacity) => {
                        let mut slot = NonNull::from(slot);
                        loop {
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
                            // SAFETY: only the first RPC head installs the store and retains this loan.
                            let storage = unsafe { events::Cold::new(slot.as_mut(), capacity) };
                            let route = events::Service {
                                bank: self.active.owner,
                                ready: readyset,
                                now,
                                storage,
                            };
                            match unsafe {
                                route.receive(
                                    ready,
                                    &mut events,
                                    book,
                                    core.as_mut(),
                                    registry,
                                    index,
                                    http,
                                    turn,
                                )
                            }? {
                                ControlFlow::Continue(Some(store)) => break store,
                                ControlFlow::Continue(None) => {}
                                ControlFlow::Break(()) => break 'service,
                            }
                        }
                    }
                };
                if unsafe { store.expire(readyset, native, now, &mut events) }.is_break() {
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
                                    bank: self.active.owner,
                                    ready: readyset,
                                    now,
                                    storage: &mut *store,
                                };
                                if unsafe {
                                    route.receive(
                                        ready,
                                        &mut events,
                                        book,
                                        core.as_mut(),
                                        registry,
                                        index,
                                        http,
                                        turn,
                                    )
                                }?
                                .is_break()
                                {
                                    break 'work;
                                }
                            }
                            Kind::Semantic => {
                                if unsafe {
                                    store.semantic::<G, _>(readyset, native, limits, &mut events)
                                }
                                .is_break()
                                {
                                    break;
                                }
                            }
                            Kind::Output => {
                                if unsafe {
                                    output::raw::produce(
                                        store,
                                        readyset,
                                        native,
                                        limits,
                                        &mut events,
                                    )
                                }
                                .is_break()
                                {
                                    break;
                                }
                            }
                        }
                        released = take(&mut store.io.egress_released);
                        continue;
                    }
                    while let Some(wake) = native.poll_wake() {
                        let http = unsafe { book.parts_mut() }.0.wake(wake);
                        if store.rows.wake(wake) != 0 || http != 0 {
                            turn.wake.wake();
                        }
                    }
                    unsafe {
                        output::raw::egress(
                            store,
                            readyset,
                            native,
                            turn.owner,
                            turn.report,
                            released,
                        )
                    };
                    if !released && store.io.work.blocked(readyset).is_none() {
                        break;
                    }
                    released = false;
                }
                if native.has_event()
                    || matches!(store.deadline(), Some(at) if at <= now)
                    || store.io.egress_released
                    || !readyset.get::<1>().is_empty()
                    || store.io.work.blocked(readyset).is_some()
                    || store.rows.has_runnable()
                {
                    turn.wake.wake();
                }
            }
            let ran = events.finish();
            progress.merge(ran);
            self.wake(book, native, turn.wake);
            let mut advance = drain::Progress::default();
            selected = graph.admit::<_, _, _, true>(
                core.as_mut(),
                book,
                registry,
                index,
                native,
                http,
                turn,
                driver,
                !matches!(parsed, Ok(Poll::Pending))
                    || matches!(self.activity(), schedule::Quiescence::Busy),
                &mut advance,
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
}
