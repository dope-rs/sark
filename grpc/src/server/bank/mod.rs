pub(in crate::server) mod lease;
mod node;

use crate::{
    Code, metadata,
    protocol::section,
    server::{
        call, config,
        runtime::{
            run::Failure,
            state::{self, State, lanes::Kind, storage, store::Store},
        },
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{app::Work, clock, ready},
    },
    manifold::network::listener::conn::Id,
};
use lease::Lease;
use node::Node;
use o3::{
    alloc::{self, array},
    buffer::{
        self,
        resident::{self, bound},
        storage::Shared,
    },
    depot::{
        capacity::Count,
        index::{self, bitmap::Fill, set},
    },
};
use sark_core::{
    life,
    manifold::{
        schedule,
        server::{self, drain},
        stream::Message as _,
    },
};
use sark_h2::{
    ServerRole,
    conn::{event, machine},
    server::{
        app,
        state::Projection,
        task::{response::Deadline, timers},
    },
    stream::Key,
};
use sark_http::field::metadata::section::rules;
use std::{cell, marker::PhantomData, mem, num, pin::Pin, ptr};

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

    pub fn is_request(head: &section::Owner) -> bool {
        for field in head.iter() {
            if field.name == b"content-type"
                && (field.value == b"application/grpc"
                    || field.value.starts_with(b"application/grpc+"))
            {
                return true;
            }
        }
        false
    }
}

const _: () = {
    assert!(
        mem::size_of::<Bank<()>>()
            == mem::size_of::<config::Limits>() + 3 * mem::size_of::<usize>()
    );
};

impl<'bank, 'd, ID, G, Route, P, T> app::Spec<'d, ID> for &'bank Bank<G>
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
    type State = State<'bank, 'd, G, Route, P, T>;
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
        Ok(State {
            storage: storage::raw::Lazy::Cold(capacity),
            active: lease,
        })
    }

    fn drive<'work, M, D, const RETRY: bool>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd,
            ServerRole,
            section::Plan,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Ignore,
        >,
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
        M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
        D: app::Diagnostic<Failure, Id<'d, ID>>,
    {
        let _reserve = work.share::<2>();
        if matches!(egress, schedule::Egress::Released) {
            state.released();
        }
        let now = driver.driver_ref().clock().now();
        let mut events = drain::Events::new(work);
        let (storage, readyset, limits) = unsafe { state.parts() };
        let store = match storage {
            storage::raw::Lazy::Ready(store) => store,
            slot @ &mut storage::raw::Lazy::Cold(capacity) => loop {
                match events.next(native) {
                    Some(server::Event::Head { message, head }) => {
                        let store = unsafe { slot.insert(limits, capacity) }
                            .map_err(Failure::Build)
                            .map_err(app::Error::Application)?;
                        unsafe {
                            store.initial::<G, _, _, _>(
                                readyset,
                                native,
                                limits,
                                now,
                                message.key(),
                                message.boundary(),
                                head.into_parts().0,
                                owner,
                                report,
                            )
                        }
                        .map_err(app::Error::Application)?;
                        break store;
                    }
                    Some(event) => drop(event),
                    None => {
                        let progress = events.finish();
                        if !progress.is_exhausted() {
                            while native.poll_wake().is_some() {}
                        }
                        return Ok(progress);
                    }
                }
            },
        };
        if unsafe { store.expire(readyset, native, now, &mut events) }.is_continue() {
            let mut released = mem::take(&mut store.io.egress_released);
            loop {
                if !released && let Some(plane) = store.io.work.next(readyset, native) {
                    match plane {
                        Kind::Protocol => match events.next(native) {
                            Some(server::Event::Head { message, head }) => unsafe {
                                store
                                    .initial::<G, _, _, _>(
                                        readyset,
                                        native,
                                        limits,
                                        now,
                                        message.key(),
                                        message.boundary(),
                                        head.into_parts().0,
                                        owner,
                                        report,
                                    )
                                    .map_err(app::Error::Application)?;
                            },
                            Some(server::Event::Data { message, data }) => {
                                if let Some(entry) = store.rows.entry(message.key()) {
                                    unsafe {
                                        Store::data(
                                            &mut store.io,
                                            entry,
                                            readyset,
                                            native,
                                            limits,
                                            data,
                                            message.boundary(),
                                        );
                                    }
                                }
                            }
                            Some(server::Event::Trailers { message, head }) => {
                                if let Some(entry) = store.rows.entry(message.key()) {
                                    unsafe {
                                        Store::trailers(
                                            &mut store.io,
                                            entry,
                                            readyset,
                                            native,
                                            head.into_parts().0,
                                            message.boundary(),
                                        );
                                    }
                                }
                            }
                            Some(server::Event::Reset { stream, .. }) => {
                                if let Some(entry) = store.rows.entry(stream) {
                                    unsafe {
                                        Store::discard(&mut store.io, entry, readyset, native)
                                    };
                                }
                            }
                            Some(event) => drop(event),
                            None => break,
                        },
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
                            if unsafe { store.produce(readyset, native, limits, &mut events) }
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
                unsafe { store.egress(readyset, native, owner, report, released) };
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
        Ok(progress)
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
        _: &mut machine::Connection<
            'd,
            ServerRole,
            section::Plan,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Ignore,
        >,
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
        native: &mut machine::Connection<
            'd,
            ServerRole,
            section::Plan,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Ignore,
        >,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, Key>,
    {
        state.close(native);
        mode.observe(life::Event::SessionClosing(owner));
    }
}
