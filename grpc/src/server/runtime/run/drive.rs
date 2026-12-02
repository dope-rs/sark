use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
};

use crate::{
    Code,
    protocol::{request, section},
    server::{
        Bank, call,
        config::{Call, Limits},
        input,
        runtime::{
            run::{self, Failure},
            state::{self, Io, State, Store, lanes, storage::raw::Lazy},
        },
    },
};
use dope::core::driver::schedule::clock;
use o3::{
    base::cell::region,
    buffer::resident::bound,
    depot::{
        index::{self, set},
        queue::links,
        raw::Project as _,
    },
    mem::slot,
};
use sark_core::{
    deadline::Book as _,
    manifold::{
        schedule,
        server::{Connection as _, drain, timing},
        stream::{Boundary, Message as _},
    },
};
use sark_h2::{
    conn::event,
    server::{
        app,
        runtime::{self, Connection, Drain, Read},
    },
};

impl<'bank, 'd, G, Route, P, T> app::Spec<'d, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: o3::buffer::raw::Initializer,
    T: Default + From<crate::metadata::Decoded>,
    G: app::Application<
            'd,
            Call = call::State<'d, Route, P, Code, T>,
            CallHead = request::Head,
            CallIo = Io<'d>,
            CallIndex = Call,
            CallLimits = Limits,
        >,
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
            storage: Lazy::Cold(capacity),
            active,
        })
    }

    fn accepts(head: &section::Owner) -> bool {
        run::is_grpc(head)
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
        let egress = mem::replace(&mut read.egress, schedule::Egress::Unchanged);
        if matches!(egress, schedule::Egress::Released)
            && let Lazy::Ready(store) = &mut state.storage
        {
            store.io.egress_released = true;
        }
        let now = read.turn.driver().driver_ref().clock().now();
        let owner = read.turn.owner();
        let wake = read.turn.wake();
        let mut events = drain::Events::new(read.turn.work());
        let readiness = &state.active.node.value;
        let root = match &mut state.storage {
            Lazy::Ready(store) => Some(store),
            storage @ &mut Lazy::Cold(capacity) => 'cold: {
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
                                    readiness,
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
                            readiness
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
                    if std::mem::take(&mut store.io.egress_released) {
                        store.egress(readiness, read, true);
                    }
                    let mut next = store.io.work.plane;
                    let mut remaining = 3;
                    let plane = loop {
                        if remaining == 0 {
                            break None;
                        }
                        remaining -= 1;
                        let plane = next;
                        next = plane.next();
                        let ready = match plane {
                            lanes::Kind::Protocol => read.connection.has_event(),
                            lanes::Kind::Semantic => !readiness.get::<0>().is_empty(),
                            lanes::Kind::Output => {
                                !readiness.get::<1>().is_empty()
                                    || store.io.work.blocked(readiness).is_some()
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
                                            readiness,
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
                                        readiness.project(index::Ordinal::new(
                                            links::Index::from(entry.key()).get(),
                                        ))
                                    };
                                    if let call::State::Input { input, .. } = entry.get_mut() {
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
                                        readiness.project(index::Ordinal::new(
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
                                            if let call::State::Input { input, .. } =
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
                                        readiness.project(index::Ordinal::new(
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
                                set::Entry::take_front(readiness, set::Id::at::<0>())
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
                                // This same bitmap selected the still-initialized Input.
                                let input = unsafe { entry.get_mut().input() };
                                unsafe {
                                    store.io.step(index, input, self.limits.input().messages())
                                }
                            } {
                                Ok(input::Turn::Idle) => {}
                                Ok(input::Turn::Pending) => ready.set(set::Id::at::<0>()),
                                Ok(input::Turn::Complete) => {
                                    region::Token::scope(|token| {
                                        // The metadata entry retains the final destructor. Its
                                        // completed Input is consumed once through this same slot.
                                        let call = token.bind(slot::raw::Vacant::new(unsafe {
                                            &mut *std::ptr::from_mut(entry.get_mut())
                                                .cast::<MaybeUninit<_>>()
                                        }));
                                        let ready = token.bind(ready);
                                        let io = token.bind(&mut store.io);
                                        // Same original completed Input and IO; static leaf initializes State.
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
                            let Some(ready) = store.io.work.output(readiness) else {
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
                            if !store.egress(readiness, read, false) {
                                break;
                            }
                        }
                    }
                }
            }
            read.connection.has_event()
                || matches!(store.deadline(), Some(at) if at <= now)
                || store.io.egress_released
                || !readiness.get::<1>().is_empty()
                || store.io.work.blocked(readiness).is_some()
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

    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        native: &mut Connection<'d, Self, E, G>,
        _: O,
    ) {
        let readiness = &state.active.node.value;
        if !readiness.get::<0>().is_empty()
            || !readiness.get::<1>().is_empty()
            || !readiness.get::<2>().is_empty()
        {
            readiness.clear();
        }
        if let Lazy::Ready(store) = &mut state.storage {
            for index in 0..store.rows.capacity() {
                let Some(mut entry) = store.rows.entry_at_mut(index) else {
                    continue;
                };
                native.streams().headers().discard(entry.key());
                let mut released = false;
                unsafe { store.io.clear_row(index, entry.get_mut(), &mut released) };
                entry.discard();
            }
            store.io.call_deadlines = None;
            store.io.egress_released = false;
            if !store.is_quiescent(readiness) {
                native.fail();
            }
        }
    }

    fn wake(state: &mut Self::State, wake: schedule::Wake<sark_h2::stream::Key>) -> bool {
        match &mut state.storage {
            Lazy::Cold(_) => false,
            Lazy::Ready(store) => store.rows.wake(wake) != 0,
        }
    }

    fn released(state: &mut Self::State) {
        if let Lazy::Ready(store) = &mut state.storage {
            store.io.egress_released = true;
        }
    }

    fn activity(state: &Self::State) -> schedule::Quiescence {
        match &state.storage {
            Lazy::Cold(_) => schedule::Quiescence::Quiet,
            Lazy::Ready(store) if store.is_quiescent(&state.active.node.value) => {
                schedule::Quiescence::Quiet
            }
            Lazy::Ready(_) => schedule::Quiescence::Busy,
        }
    }
}

impl<'bank, 'd, G, Route, P, T> app::Timed<'d, G> for &'bank Bank
where
    P: Iterator,
    for<'value> &'value P::Item: o3::buffer::raw::Initializer,
    T: Default + From<crate::metadata::Decoded>,
    G: app::Application<
            'd,
            Call = call::State<'d, Route, P, Code, T>,
            CallHead = request::Head,
            CallIo = Io<'d>,
            CallIndex = Call,
            CallLimits = Limits,
        >,
{
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>> {
        match &state.storage {
            Lazy::Cold(_) => None,
            Lazy::Ready(store) => store.deadline(),
        }
    }
}

impl<'bank, 'd, R, G> app::Select<'d, R, G> for &'bank Bank
where
    Self: app::Spec<'d, G, Fields = section::Plan>,
{
    const ENABLED: bool = true;
    fn begin<ID, M, P>(
        router: std::pin::Pin<&mut R>,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <Self::Fields as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<Self::Fields>,
        >,
        book: &mut sark_h2::server::task::Requests<'d, R, 9>,
        tasks: &mut sark_h2::server::task::TaskTable,
        index: &mut sark_h2::server::task::TaskIndex<R::Task>,
        mode: &mut M,
        limits: sark_h2::server::Config,
        turn: &mut app::Turn<'_, '_, 'd, dope::manifold::network::listener::conn::Id<'d, ID>>,
        connection: &mut sark_h2::conn::machine::Connection<
            'd,
            sark_h2::ServerRole,
            Self::Fields,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        key: sark_h2::stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<sark_h2::frame::numbers::ErrorCode>, sark_h2::conn::Error>
    where
        ID: dope::core::driver::route::Identity + 'd,
        R: sark_h2::server::task::TaskCases<'d, ID>,
        M: sark_h2::server::task::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
        P: app::Response<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        R::begin_prefixed(
            router,
            head,
            book,
            connection,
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
