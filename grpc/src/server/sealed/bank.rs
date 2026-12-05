use crate::server::sealed::{Lease, Node};
use crate::{
    Code, metadata,
    protocol::section,
    server::{
        Connection, call, config,
        runtime::{
            run::Failure,
            state::{self, lanes::Kind, storage},
        },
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
use o3::{
    alloc::{self, array},
    buffer::{self, resident::bound},
    depot::{
        capacity::Count,
        index::{self, bitmap::Fill, set},
    },
};
use sark_core::{
    life,
    manifold::{schedule, server::drain},
};
use sark_h2::{
    conn::event,
    server::{
        app,
        runtime::input,
        state::Projection,
        task::{response::Deadline, timers},
    },
    stream::Key,
};
use std::{cell, marker::PhantomData, mem, num, pin::Pin, ptr, task::Poll};

pub struct Bank<G> {
    pub(super) limits: config::Limits,
    pub(super) block: array::raw::Block<Node, num::NonZero<u32>>,
    pub(super) free: cell::Cell<Option<ptr::NonNull<Node>>>,
    route: PhantomData<fn() -> G>,
}

impl<G> Bank<G> {
    pub fn try_new(cap: num::NonZero<u32>, limits: config::Limits) -> Result<Self, alloc::Error> {
        let domain = index::Domain::from(Count::new(limits.calls.get()));
        let mut first = None;
        let block = array::raw::Block::try_new(cap, ())?.try_init(|slot| {
            let node = Node {
                value: set::State::try_new(domain, [Fill::Empty; 3])?,
                next: cell::Cell::new(first),
            };
            first = Some(slot);
            Ok::<_, alloc::Error>(node)
        })?;
        Ok(Self {
            limits,
            block,
            free: cell::Cell::new(first),
            route: PhantomData,
        })
    }
}

const _: () = {
    assert!(
        mem::size_of::<Bank<()>>()
            == mem::size_of::<config::Limits>() + 3 * mem::size_of::<usize>()
    );
};

impl<'bank, 'd, ID, G, Route, P, T> app::raw::Spec<'d, ID> for &'bank Bank<G>
where
    ID: Identity + 'd,
    P: Iterator,
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
{
    type Failure = Failure;
    type Fields = section::Plan;
    type Egress = bound::Unbounded;
    type State = state::raw::Active<'bank, 'd, G, Route, P, T>;
    const TIMING: bool = true;
    const FAULT: bool = true;
    const ARM_AFTER_FLUSH: bool = true;
    type Build = state::Error;
    type Evidence = event::Ignore;
    type Work = ();
    type Config = ();

    fn layout(&self, _: &()) -> app::Layout {
        self.limits.layout()
    }

    fn state(&self, capacity: app::Capacity, _: &()) -> Result<Self::State, Self::Build> {
        Ok(state::raw::Active {
            storage: storage::raw::Lazy::Cold(capacity),
            active: Lease::take(self, capacity)?,
        })
    }

    unsafe fn drive<'s, 'w, 'work, W, M, D>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, event::Ignore>,
        mut source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
        _: &mut (),
        _: &(),
        work: Work<'work, 'd>,
        owner: Id<'d, ID>,
        wake: ready::Target<'d>,
        driver: &mut Local<'d>,
        _: &mut M,
        report: &mut D,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
        D: app::Diagnostic<Failure, Id<'d, ID>>,
    {
        use crate::server::output::raw;

        if matches!(egress, schedule::Egress::Released) {
            state.released();
        }
        let now = driver.driver_ref().clock().now();
        let mut total = drain::Progress::default();
        loop {
            let mut parsed = Ok(Poll::Ready(()));
            let mut events = drain::Events::new(work);
            let (readyset, limits) = state.active.parts();
            let store = match &mut state.storage {
                storage::raw::Lazy::Ready(store) => store,
                slot @ &mut storage::raw::Lazy::Cold(capacity) => {
                    let mut slot = ptr::NonNull::from(slot);
                    loop {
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
                        // SAFETY: only the first head retains the slot borrow and ends the loop.
                        let storage = unsafe { state::raw::Cold::new(slot.as_mut(), capacity) };
                        let route = state::raw::Service {
                            lease: &state.active,
                            now,
                            storage,
                        };
                        if let Some(store) = unsafe { route.dispatch(ready, owner, report) }
                            .map_err(app::Error::Application)?
                        {
                            break store;
                        }
                    }
                }
            };
            if unsafe { store.expire(readyset, native, now, &mut events) }.is_continue() {
                let mut released = mem::take(&mut store.io.egress_released);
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
                                let route = state::raw::Service {
                                    lease: &state.active,
                                    now,
                                    storage: &mut *store,
                                };
                                unsafe { route.dispatch(ready, owner, report) }
                                    .map_err(app::Error::Application)?;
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
                                    raw::produce(store, readyset, native, limits, &mut events)
                                }
                                .is_break()
                                {
                                    break;
                                }
                            }
                        }
                        released = mem::take(&mut store.io.egress_released);
                        continue;
                    }
                    while let Some(wake) = native.poll_wake() {
                        store.rows.wake(wake);
                    }
                    unsafe { raw::egress(store, readyset, native, owner, report, released) };
                    if !released && store.io.work.blocked(readyset).is_none() {
                        break;
                    }
                    released = false;
                }
            }
            let rearm = native.has_event()
                || matches!(store.deadline(), Some(at) if at <= now)
                || store.io.egress_released
                || !readyset.get::<1>().is_empty()
                || store.io.work.blocked(readyset).is_some()
                || store.rows.has_runnable();
            let progress = events.finish();
            if rearm && !progress.is_exhausted() {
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

    fn activity(state: &Self::State) -> schedule::Quiescence {
        state.activity()
    }

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>> {
        state.deadline()
    }

    fn expire<M, D>(
        self: Pin<&mut Self>,
        _: &mut Self::State,
        _: &mut Connection<'d, event::Ignore>,
        _: Id<'d, ID>,
        _: &mut Projection<'_, 'd, M, D>,
        _: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, Key>,
        D: timers::Policy<'d>,
    {
        Deadline::Ready
    }

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, event::Ignore>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, Key>,
    {
        state.close(native);
        mode.observe(life::Event::SessionClosing(owner));
    }
}
