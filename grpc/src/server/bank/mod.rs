pub(in crate::server) mod lease;
mod node;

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
use lease::Lease;
use node::Node;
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
    manifold::{schedule, server::drain, stream::Boundary},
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
    pub(in crate::server) limits: config::Limits,
    block: array::raw::Block<Node, num::NonZero<u32>>,
    free: cell::Cell<Option<ptr::NonNull<Node>>>,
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
        let bank = *self;
        let first = bank.free.get().ok_or(state::Error::Connections {
            capacity: *bank.block.extent(),
        })?;
        let node = unsafe { first.as_ref() };
        bank.free.set(node.next.get());
        let lease = Lease { owner: bank, node };
        let extent = node.value.capacity();
        if extent != capacity.streams().get() {
            return Err(state::Error::Extent {
                requested: capacity.streams(),
                capacity: extent,
            });
        }
        Ok(state::raw::Active {
            storage: storage::raw::Lazy::Cold(capacity),
            active: lease,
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

        let _reserve = work.share::<2>();
        if matches!(egress, schedule::Egress::Released) {
            state.released();
        }
        let now = driver.driver_ref().clock().now();
        let mut total = drain::Progress::default();
        loop {
            let mut parsed = Ok(Poll::Ready(()));
            let mut events = drain::Events::new(work);
            let (storage, readyset, limits) = (
                &mut state.storage,
                &state.active.node.value,
                &state.active.owner.limits,
            );
            let store = match storage {
                storage::raw::Lazy::Ready(store) => store,
                slot @ &mut storage::raw::Lazy::Cold(capacity) => loop {
                    let Some(mut ready) = (unsafe {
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
                    match unsafe { ready.get_mut() } {
                        event::Event::Head {
                            stream_id: sid,
                            head,
                            boundary,
                        } => {
                            let (key, boundary, head) =
                                (*sid, *boundary, unsafe { ptr::read(head) });
                            let native = unsafe {
                                ready.finish::<false>(
                                    matches!(boundary, Boundary::End).then_some(key),
                                )
                            };
                            let store = unsafe { slot.insert(limits, capacity) }
                                .map_err(Failure::Build)
                                .map_err(app::Error::Application)?;
                            unsafe {
                                store.initial::<G, _, _, _>(
                                    readyset,
                                    native,
                                    limits,
                                    now,
                                    key,
                                    boundary,
                                    head.into_parts().0,
                                    owner,
                                    report,
                                )
                            }
                            .map_err(app::Error::Application)?;
                            break store;
                        }
                        event::Event::Data {
                            stream_id: sid,
                            data,
                            boundary,
                        } => {
                            let key = matches!(*boundary, Boundary::End).then_some(*sid);
                            unsafe {
                                ptr::drop_in_place(data);
                                ready.finish::<false>(key);
                            }
                        }
                        event::Event::Trailers {
                            stream_id: sid,
                            head,
                            boundary,
                        } => {
                            let key = matches!(*boundary, Boundary::End).then_some(*sid);
                            unsafe {
                                ptr::drop_in_place(head);
                                ready.finish::<false>(key);
                            }
                        }
                        event::Event::StreamReset { stream_id: sid, .. } => {
                            let key = *sid;
                            unsafe { ready.finish::<true>(Some(key)) };
                        }
                        event::Event::GoAway { debug, .. } => unsafe {
                            ptr::drop_in_place(debug);
                            ready.finish::<false>(None);
                        },
                        event::Event::PushPromise { head, .. } => unsafe {
                            ptr::drop_in_place(head);
                            ready.finish::<false>(None);
                        },
                        event::Event::PrefaceComplete
                        | event::Event::SettingsApplied
                        | event::Event::SettingsAck
                        | event::Event::Ping { .. } => {
                            unsafe { ready.finish::<false>(None) };
                        }
                        event::Event::EgressRetired { write } => match *write {},
                    }
                },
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
                                let Some(mut ready) = (unsafe {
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
                                match unsafe { ready.get_mut() } {
                                    event::Event::Head {
                                        stream_id: sid,
                                        head,
                                        boundary,
                                    } => {
                                        let (key, boundary, head) =
                                            (*sid, *boundary, unsafe { ptr::read(head) });
                                        let native = unsafe {
                                            ready.finish::<false>(
                                                matches!(boundary, Boundary::End).then_some(key),
                                            )
                                        };
                                        unsafe {
                                            store.initial::<G, _, _, _>(
                                                readyset,
                                                native,
                                                limits,
                                                now,
                                                key,
                                                boundary,
                                                head.into_parts().0,
                                                owner,
                                                report,
                                            )
                                        }
                                        .map_err(app::Error::Application)?;
                                    }
                                    event::Event::Data {
                                        stream_id: sid,
                                        data,
                                        boundary,
                                    } => {
                                        let (key, boundary, data) =
                                            (*sid, *boundary, unsafe { ptr::read(data) });
                                        let native = unsafe {
                                            ready.finish::<false>(
                                                matches!(boundary, Boundary::End).then_some(key),
                                            )
                                        };
                                        if let Some(entry) = store.rows.entry(key) {
                                            unsafe {
                                                state::raw::Store::data(
                                                    &mut store.io,
                                                    entry,
                                                    readyset,
                                                    native,
                                                    limits,
                                                    data,
                                                    boundary,
                                                )
                                            };
                                        }
                                    }
                                    event::Event::Trailers {
                                        stream_id: sid,
                                        head,
                                        boundary,
                                    } => {
                                        let (key, boundary, head) =
                                            (*sid, *boundary, unsafe { ptr::read(head) });
                                        let native = unsafe {
                                            ready.finish::<false>(
                                                matches!(boundary, Boundary::End).then_some(key),
                                            )
                                        };
                                        if let Some(entry) = store.rows.entry(key) {
                                            unsafe {
                                                state::raw::Store::trailers(
                                                    &mut store.io,
                                                    entry,
                                                    readyset,
                                                    native,
                                                    head.into_parts().0,
                                                    boundary,
                                                )
                                            };
                                        }
                                    }
                                    event::Event::StreamReset { stream_id: sid, .. } => {
                                        let key = *sid;
                                        let native = unsafe { ready.finish::<true>(Some(key)) };
                                        if let Some(entry) = store.rows.entry(key) {
                                            unsafe {
                                                state::raw::Store::discard(
                                                    &mut store.io,
                                                    entry,
                                                    readyset,
                                                    native,
                                                )
                                            };
                                        }
                                    }
                                    event::Event::GoAway { debug, .. } => unsafe {
                                        ptr::drop_in_place(debug);
                                        ready.finish::<false>(None);
                                    },
                                    event::Event::PushPromise { head, .. } => unsafe {
                                        ptr::drop_in_place(head);
                                        ready.finish::<false>(None);
                                    },
                                    event::Event::PrefaceComplete
                                    | event::Event::SettingsApplied
                                    | event::Event::SettingsAck
                                    | event::Event::Ping { .. } => {
                                        unsafe { ready.finish::<false>(None) };
                                    }
                                    event::Event::EgressRetired { write } => match *write {},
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
