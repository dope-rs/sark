pub(in crate::server) mod lease;
mod node;

use crate::{
    Code, metadata,
    protocol::{request, section},
    server::{
        call, config, input,
        runtime::{
            run::Failure,
            state::{self, State, Store, lanes, storage},
        },
    },
};
use dope::{
    core::driver::{
        route,
        schedule::{clock, ready},
    },
    manifold::network::listener::conn::Id,
};
use lease::Lease;
use node::Node;
use o3::{
    alloc::{self, array},
    base::cell::region,
    buffer::{self, resident, resident::bound, storage::Shared},
    depot::{
        self,
        capacity::Count,
        index::{self, bitmap::Fill, set},
        map::direct,
        queue::links,
    },
    mem::slot,
};
use sark_core::{
    deadline::Book as _,
    life::{self, exchange},
    manifold::{
        schedule,
        server::{Connection as _, drain, timing},
        stream::{Boundary, Message as _},
    },
};
use sark_h2::{
    ServerRole,
    conn::{self, event, machine},
    frame::numbers::ErrorCode,
    server::{
        self, app,
        runtime::{self, Drain, Read},
        task::{self, registry, timers},
    },
    stream::Key,
};
use sark_http::field::metadata::section::{
    Policy, rules,
    state::{RetainedHead, Selected},
};
use std::{
    cell,
    mem::{self, MaybeUninit},
    num,
    ops::ControlFlow,
    pin::Pin,
    ptr,
};

pub struct Bank {
    pub(in crate::server) limits: config::Limits,
    block: array::raw::Block<Node, num::NonZero<u32>>,
    free: cell::Cell<Option<ptr::NonNull<Node>>>,
}

impl Bank {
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
        })
    }

    pub(in crate::server) fn try_take(
        &self,
        cap: app::Capacity,
    ) -> Result<Lease<'_>, state::Error> {
        let first = self.free.get().ok_or(state::Error::Connections {
            capacity: *self.block.extent(),
        })?;
        let node = unsafe { first.as_ref() };
        self.free.set(node.next.get());
        let lease = Lease { owner: self, node };
        let capacity = node.value.capacity();
        if capacity != cap.streams().get() {
            return Err(state::Error::Extent {
                requested: cap.streams(),
                capacity,
            });
        }
        Ok(lease)
    }
}

const _: () = {
    assert!(
        mem::size_of::<Bank>() == mem::size_of::<config::Limits>() + 3 * mem::size_of::<usize>()
    );
};

impl<'bank, 'd, G, Route, P, T> app::Spec<'d, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
{
    type Failure = Failure;
    type Fields = section::Plan;
    type Egress = bound::Unbounded;
    type State = State<'bank, 'd, Route, P, T>;
    type Timing = timing::On;
    type Build = state::Error;

    fn layout(&self) -> app::Layout {
        self.limits.layout()
    }

    fn state(&self, capacity: app::Capacity) -> Result<Self::State, Self::Build> {
        let active = self.try_take(capacity)?;
        Ok(State {
            storage: storage::raw::Lazy::Cold(capacity),
            active,
        })
    }

    fn is_request(head: &section::Owner) -> bool {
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

    fn drive<'a, 'work, E, O, H, D>(
        &mut self,
        state: &mut Self::State,
        read: &mut Read<'a, 'work, 'd, Self, E, O, H, D, G>,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        E: event::Evidence,
        O: Copy,
        D: app::Diagnostic<Failure, O>,
        Read<'a, 'work, 'd, Self, E, O, H, D, G>: Drain<'d, App = Self, Router = G, Evidence = E>,
    {
        use depot::raw::Project as _;

        let egress = mem::replace(&mut read.egress, schedule::Egress::Unchanged);
        if matches!(egress, schedule::Egress::Released)
            && let storage::raw::Lazy::Ready(store) = &mut state.storage
        {
            store.io.egress_released = true;
        }
        let now = read.turn.driver().driver_ref().clock().now();
        let owner = read.turn.owner();
        let wake = read.turn.wake();
        let mut events = drain::Events::new(read.turn.work());
        let readyset = &state.active.node.value;
        let root = match &mut state.storage {
            storage::raw::Lazy::Ready(store) => Some(store),
            storage @ &mut storage::raw::Lazy::Cold(capacity) => 'cold: {
                while read.connection.has_event() {
                    let event = match read.next(&mut events, ()).map_err(app::Error::Connection)? {
                        ControlFlow::Break(()) => break,
                        ControlFlow::Continue(None) => continue,
                        ControlFlow::Continue(Some(event)) => event,
                    };
                    match event {
                        runtime::Event::Head { message, head } => {
                            let key = message.key();
                            let store = Store::try_new(&self.limits, capacity)
                                .map_err(Failure::Build)
                                .map_err(app::Error::Application)?;
                            let store = storage.insert(store);
                            store.io.work.plane = lanes::Kind::Semantic;
                            store
                                .initial::<G, _, _, _>(
                                    readyset,
                                    read.connection,
                                    &self.limits,
                                    now,
                                    key,
                                    message.boundary(),
                                    head.into_parts().0,
                                    owner,
                                    read.report,
                                )
                                .map_err(app::Error::Application)?;
                            break 'cold Some(store);
                        }
                        runtime::Event::Data { selected, .. }
                        | runtime::Event::Trailers { selected, .. }
                        | runtime::Event::Reset { selected } => match selected {},
                    }
                }
                None
            }
        };
        let rearm = if let Some(store) = root {
            'work: {
                while matches!(store.deadline(), Some(at) if at <= now) {
                    let Some(_permit) = events.permit() else {
                        break 'work;
                    };
                    let key = match &mut store.io.call_deadlines {
                        Some(book) => match book.pop_due(now.into()) {
                            Some(item) => item.key,
                            None => {
                                read.connection.fail();
                                continue;
                            }
                        },
                        None => {
                            read.connection.fail();
                            continue;
                        }
                    };
                    let capacity = store.rows.capacity();
                    if let Some(entry) = store.rows.entry(key) {
                        let ready = unsafe {
                            readyset
                                .project(index::Ordinal::new(links::Index::from(entry.key()).get()))
                        };
                        Store::fail::<G, E>(
                            &mut store.io,
                            entry,
                            ready,
                            read.connection,
                            Code::DeadlineExceeded,
                            capacity,
                        );
                    }
                }
                loop {
                    if mem::take(&mut store.io.egress_released) {
                        store.egress(readyset, read, true);
                    }
                    let mut next = store.io.work.plane;
                    let mut left = 3;
                    let plane = loop {
                        if left == 0 {
                            break None;
                        }
                        left -= 1;
                        let plane = next;
                        next = plane.next();
                        let ready = match plane {
                            lanes::Kind::Protocol => read.connection.has_event(),
                            lanes::Kind::Semantic => !readyset.get::<0>().is_empty(),
                            lanes::Kind::Output => {
                                !readyset.get::<1>().is_empty()
                                    || store.io.work.blocked(readyset).is_some()
                            }
                        };
                        if ready {
                            store.io.work.plane = next;
                            break Some(plane);
                        }
                    };
                    match plane {
                        Some(lanes::Kind::Protocol) => {
                            let capacity = store.rows.capacity();
                            let event = match read
                                .next(&mut events, &mut store.rows)
                                .map_err(app::Error::Connection)?
                            {
                                ControlFlow::Break(()) => break,
                                ControlFlow::Continue(None) => continue,
                                ControlFlow::Continue(Some(event)) => event,
                            };
                            match event {
                                runtime::Event::Head { message, head } => {
                                    store
                                        .initial::<G, _, _, _>(
                                            readyset,
                                            read.connection,
                                            &self.limits,
                                            now,
                                            message.key(),
                                            message.boundary(),
                                            head.into_parts().0,
                                            owner,
                                            read.report,
                                        )
                                        .map_err(app::Error::Application)?;
                                }
                                runtime::Event::Data {
                                    selected: mut entry,
                                    data,
                                    boundary,
                                } => {
                                    let ready = unsafe {
                                        readyset.project(index::Ordinal::new(
                                            links::Index::from(entry.key()).get(),
                                        ))
                                    };
                                    if let call::raw::State::Input { input, .. } = entry.get_mut() {
                                        let limits = self.limits.input();
                                        match unsafe {
                                            store.io.stage(
                                                ready.index().raw(),
                                                input,
                                                data,
                                                boundary,
                                                limits.stream_wire(),
                                                limits.wire(),
                                            )
                                        } {
                                            Ok(wake) => {
                                                if wake {
                                                    ready.set(set::Id::at::<0>());
                                                }
                                            }
                                            Err(code) => Store::fail::<G, E>(
                                                &mut store.io,
                                                entry,
                                                ready,
                                                read.connection,
                                                code,
                                                capacity,
                                            ),
                                        }
                                    } else {
                                        drop(data);
                                    }
                                }
                                runtime::Event::Trailers {
                                    selected: mut entry,
                                    head,
                                    boundary,
                                } => {
                                    let ready = unsafe {
                                        readyset.project(index::Ordinal::new(
                                            links::Index::from(entry.key()).get(),
                                        ))
                                    };
                                    match request::Head::trailers(head.into_parts().0) {
                                        Err(error) => Store::fail::<G, E>(
                                            &mut store.io,
                                            entry,
                                            ready,
                                            read.connection,
                                            error.code(),
                                            capacity,
                                        ),
                                        Ok(trailers) => {
                                            if let call::raw::State::Input { input, .. } =
                                                entry.get_mut()
                                                && matches!(boundary, Boundary::End)
                                            {
                                                input.trailers = T::from(trailers);
                                                input.boundary = Boundary::End;
                                                ready.set(set::Id::at::<0>());
                                            }
                                        }
                                    }
                                }
                                runtime::Event::Reset { selected: entry } => {
                                    let ready = unsafe {
                                        readyset.project(index::Ordinal::new(
                                            links::Index::from(entry.key()).get(),
                                        ))
                                    };
                                    Store::discard::<G, E>(
                                        &mut store.io,
                                        entry,
                                        ready,
                                        read.connection,
                                        capacity,
                                    );
                                }
                            }
                        }
                        Some(lanes::Kind::Semantic) => {
                            let Some(_permit) = events.permit() else {
                                break;
                            };
                            let Some(selected) =
                                set::Entry::take_front(readyset, set::Id::at::<0>())
                            else {
                                read.connection.fail();
                                break;
                            };
                            let ready = selected.into_entry();
                            let index = ready.index().raw();
                            let capacity = store.rows.capacity();
                            let Some(mut entry) = store.rows.entry_at_mut(index) else {
                                read.connection.fail();
                                break;
                            };
                            match {
                                let input = unsafe { entry.get_mut().input() };
                                unsafe {
                                    store.io.step(index, input, self.limits.input().messages())
                                }
                            } {
                                Ok(input::Turn::Idle) => {}
                                Ok(input::Turn::Pending) => ready.set(set::Id::at::<0>()),
                                Ok(input::Turn::Complete) => {
                                    region::Token::scope(|token| {
                                        let call = token.bind(slot::raw::Vacant::new(unsafe {
                                            &mut *ptr::from_mut(entry.get_mut())
                                                .cast::<MaybeUninit<_>>()
                                        }));
                                        let ready = token.bind(ready);
                                        let io = token.bind(&mut store.io);
                                        unsafe { G::respond_call(call, ready, io, &self.limits) };
                                    });
                                    entry.activate(schedule::Activation::control(None));
                                }
                                Err(code) => Store::fail::<G, E>(
                                    &mut store.io,
                                    entry,
                                    ready,
                                    read.connection,
                                    code,
                                    capacity,
                                ),
                            }
                        }
                        Some(lanes::Kind::Output) => {
                            let Some(_permit) = events.permit() else {
                                break;
                            };
                            let Some(ready) = store.io.work.output(readyset) else {
                                read.connection.fail();
                                break;
                            };
                            let Some(entry) = store.rows.entry_at_mut(ready.index().raw()) else {
                                read.connection.fail();
                                break;
                            };
                            Store::produce(&mut store.io, entry, ready, &self.limits);
                        }
                        None => {
                            store.egress(readyset, read, false);
                            if store.io.work.blocked(readyset).is_none() {
                                break;
                            }
                        }
                    }
                }
            }
            read.connection.has_event()
                || matches!(store.deadline(), Some(at) if at <= now)
                || store.io.egress_released
                || !readyset.get::<1>().is_empty()
                || store.io.work.blocked(readyset).is_some()
                || store.rows.has_runnable()
        } else {
            let pending = read.connection.has_event();
            if !pending {
                while read.poll_wake().is_some() {}
            }
            pending
        };
        let progress = events.finish();
        if rearm && !progress.is_exhausted() {
            wake.wake();
        }
        Ok(progress)
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        match &state.storage {
            storage::raw::Lazy::Cold(_) => schedule::Quiescence::Quiet,
            storage::raw::Lazy::Ready(store) if store.is_quiescent(&state.active.node.value) => {
                schedule::Quiescence::Quiet
            }
            storage::raw::Lazy::Ready(_) => schedule::Quiescence::Busy,
        }
    }
}

impl<'bank, 'd, G, Route, P, T> app::Service<'d, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
{
    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd, ServerRole, Self::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        _: O,
    ) {
        let readyset = &state.active.node.value;
        if !readyset.get::<0>().is_empty()
            || !readyset.get::<1>().is_empty()
            || !readyset.get::<2>().is_empty()
        {
            readyset.clear();
        }
        if let storage::raw::Lazy::Ready(store) = &mut state.storage {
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
                native.fail();
            }
        }
    }
}

impl<'bank, 'd, G, Route, P, T> app::Timed<'d, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
{
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>> {
        match &state.storage {
            storage::raw::Lazy::Cold(_) => None,
            storage::raw::Lazy::Ready(store) => store.deadline(),
        }
    }
}

impl<'bank, 'd, R, G, Route, P, T> app::Select<'d, R, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: buffer::raw::Initializer,
    T: Default + From<metadata::Decoded>,
    G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
{
    const ENABLED: bool = true;

    fn wake(
        state: &mut Self::State,
        requests: &mut schedule::Runtime<Key, R::Incoming, conn::DataBlock, 9>,
        wake: schedule::Wake<Key>,
        parent: ready::Target<'d>,
    ) where
        R: task::RequestTypes<'d>,
    {
        let http = requests.wake(wake) != 0;
        let active = match &mut state.storage {
            storage::raw::Lazy::Cold(_) => false,
            storage::raw::Lazy::Ready(store) => store.rows.wake(wake) != 0,
        };
        if active || http {
            parent.wake();
        }
    }

    fn released(
        state: &mut Self::State,
        requests: &mut schedule::Runtime<Key, R::Incoming, conn::DataBlock, 9>,
    ) where
        R: task::RequestTypes<'d>,
    {
        requests.wake_egress();
        if let storage::raw::Lazy::Ready(store) = &mut state.storage {
            store.io.egress_released = true;
        }
    }

    fn closing<E: event::Evidence, O: Copy, M>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut machine::Connection<
            'd, ServerRole, Self::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        owner: O,
        mode: &mut M,
    ) where
        M: life::Mode<O, Key>,
    {
        <Self as app::Service<'d, G>>::close(self, state, carrier, owner);
        mode.observe(life::Event::SessionClosing(owner));
    }

    fn deadline<D: timers::Policy<'d>>(
        &self,
        service: &Self::State,
        timers: &D,
        state: &mut D::State,
    ) -> Option<clock::Deadline<'d>> {
        D::controller(timers, state)
            .and_then(|timer| timer.deadline())
            .into_iter()
            .chain(<Self as app::Timed<'d, G>>::deadline(self, service))
            .min()
    }

    fn begin<ID, M, D>(
        router: Pin<&mut R>,
        head: RetainedHead<<Self::Fields as Policy>::Block, Selected<Self::Fields>>,
        book: &mut task::raw::Requests<'d, R, 9>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<Key, R::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut app::Turn<'_, '_, 'd, Id<'d, ID>>,
        conn: &mut machine::Connection<'d, ServerRole, Self::Fields, Shared<resident::State<'d>>>,
        key: Key,
        boundary: Boundary,
        report: &mut D,
    ) -> Result<ControlFlow<ErrorCode>, conn::Error>
    where
        ID: route::Identity + 'd,
        R: task::raw::Cases<'d, ID>,
        M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
        D: app::Response<exchange::Id<Id<'d, ID>, Key>>,
    {
        R::begin_prefix(
            router,
            head,
            book,
            conn,
            key,
            boundary,
            turn.owner(),
            turn.wake(),
            tasks,
            index,
            turn.work(),
            limits,
            mode,
            report,
        )
    }
}
