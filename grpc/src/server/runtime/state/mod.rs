use crate::{
    Code, metadata,
    protocol::section,
    server::{
        Bank, Lease, call,
        config::{Call, Limits},
        runtime::run::Failure,
    },
};
use dope::{
    core::driver::{
        Local,
        route::Identity,
        schedule::{clock, ready},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    buffer::{self, resident, storage::Shared},
    depot::index::set,
};
use sark_core::{
    life::{self, exchange},
    manifold::{
        schedule,
        server::{Connection as _, drain},
    },
};
use sark_h2::{
    ServerRole,
    conn::{event, machine},
    frame::numbers::ErrorCode,
    server::{
        self, app,
        task::{self, timers},
    },
    stream::Key,
};
use sark_http::{field::metadata::section::rules, owner::cause};
use std::{mem, ops::ControlFlow, pin::Pin};

mod error;
pub(in crate::server) mod lanes;
pub mod raw;
pub(in crate::server) mod storage;
pub(in crate::server) mod store;
pub use error::Error;
use lanes::Kind;
use store::Store;

type Marked = set::State<Call, usize, 3>;
type Connection<'d, E> = machine::Connection<
    'd,
    ServerRole,
    section::Plan,
    Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

pub struct State<'bank, 'd, G, Route, P: Iterator, T = ()> {
    pub(in crate::server) storage: storage::raw::Lazy<Store<'d, Route, P, T>>,
    pub(in crate::server) active: Lease<'bank, G>,
}

impl<'d, G, Route, P: Iterator, T> State<'_, 'd, G, Route, P, T> {
    /// # Safety
    /// Keep this store, bitmap and limits together. Preserve row and plane ownership.
    pub(in crate::server) unsafe fn parts(
        &mut self,
    ) -> (
        &mut storage::raw::Lazy<Store<'d, Route, P, T>>,
        &Marked,
        &Limits,
    ) {
        (
            &mut self.storage,
            &self.active.node.value,
            &self.active.owner.limits,
        )
    }

    pub fn released(&mut self) {
        if let storage::raw::Lazy::Ready(store) = &mut self.storage {
            store.io.egress_released = true;
        }
    }

    fn wake<I>(
        &mut self,
        book: &mut task::raw::Requests<I, 9>,
        native: &mut Connection<'d, event::Retirement>,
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

impl<'d, G, Route, P: Iterator, T> State<'_, 'd, G, Route, P, T>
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

    pub fn close<E: event::Evidence>(&mut self, native: &mut Connection<'d, E>) {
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
                native.fail();
            }
        }
    }

    pub fn drive_http<ID, C, M, D, const RETRY: bool>(
        &mut self,
        mut core: Pin<&mut C>,
        book: &mut task::raw::Requests<C::Incoming, 9>,
        registry: &mut C::Registry,
        index: &mut C::Index,
        native: &mut Connection<'d, event::Retirement>,
        graph: &mut C::Work,
        http: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, Id<'d, ID>, M, D>,
        driver: &mut Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, app::Error<Failure>>
    where
        ID: Identity + 'd,
        G: call::raw::Application<'d, Call = call::raw::State<'d, Route, P, Code, T>>,
        C: task::raw::Worker<'d, ID>,
        M: life::Mode<Id<'d, ID>, Key, Observer: timers::Transitions>,
        D: app::Diagnostic<Failure, Id<'d, ID>>,
    {
        use sark_core::manifold::{
            server::{Connection as _, Event},
            stream::Message as _,
        };
        use sark_h2::server::task::raw::Schedule as _;

        if matches!(egress, schedule::Egress::Released) {
            unsafe { book.parts_mut() }.0.wake_egress();
            self.released();
        }
        self.wake(book, native, turn.wake);
        let mut progress = drain::Progress::default();
        let runnable = matches!(self.activity(), schedule::Quiescence::Busy);
        if !matches!(
            graph.admit::<_, _, _, true>(
                core.as_mut(),
                book,
                registry,
                index,
                native,
                http,
                turn,
                driver,
                runnable,
                &mut progress,
            ),
            task::raw::Outcome::Ingress,
        ) {
            return Ok(progress);
        }
        let now = driver.driver_ref().clock().now();
        let mut events = drain::Events::new(turn.work);
        'service: {
            let (storage, readyset, limits) = unsafe { self.parts() };
            let store = match storage {
                storage::raw::Lazy::Ready(store) => store,
                slot @ &mut storage::raw::Lazy::Cold(capacity) => loop {
                    let Some(mut ready) = native.ready() else {
                        break 'service;
                    };
                    if let Some((key, data, boundary)) = ready.data_stream() {
                        if unsafe {
                            book.data_ready(
                                ready,
                                key,
                                data,
                                boundary,
                                &mut events,
                                core.as_mut(),
                                registry,
                                index,
                                http,
                                turn,
                            )
                        }
                        .is_break()
                        {
                            break 'service;
                        }
                        continue;
                    }
                    if events.permit().is_none() {
                        break 'service;
                    }
                    if M::ENABLED
                        && let Some(cause) = ready.rejection()
                    {
                        turn.mode.diagnostic(cause);
                    }
                    match drain::Ready::take(ready) {
                        Event::Head { message, head } => {
                            let key = message.key();
                            if Bank::<G>::is_request(head.fields()) {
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
                                        message.boundary(),
                                        head.into_parts().0,
                                        turn.owner,
                                        turn.report,
                                    )
                                }
                                .map_err(app::Error::Application)?;
                                break store;
                            }
                            turn.mode
                                .observe(life::Event::ExchangeOpened(exchange::Id::new(
                                    turn.owner, key,
                                )));
                            if let ControlFlow::Break(code) = core.as_mut().begin_prefix(
                                head,
                                book,
                                native,
                                key,
                                message.boundary(),
                                registry,
                                index,
                                http,
                                turn,
                            )? {
                                book.rejected(
                                    native,
                                    core.as_mut(),
                                    registry,
                                    index,
                                    turn.owner,
                                    key,
                                    code,
                                    turn.mode,
                                );
                            }
                        }
                        Event::Trailers { message, head } => {
                            book.trailers(
                                native,
                                message.key(),
                                message.boundary(),
                                core.as_mut(),
                                registry,
                                index,
                                http,
                                turn,
                            );
                            drop(head);
                        }
                        Event::Reset {
                            stream,
                            reason,
                            retired,
                        } => {
                            book.peer_reset(
                                native,
                                stream,
                                ErrorCode::from_reason(reason),
                                retired,
                                core.as_mut(),
                                registry,
                                index,
                                turn.owner,
                                turn.mode,
                            );
                        }
                        Event::Retired(write) => {
                            write.release(turn.mode, turn.owner, cause::Staging::PeerRetired)
                        }
                        Event::Established => turn
                            .mode
                            .observe(life::Event::SessionEstablished(turn.owner)),
                        Event::Control => {}
                        Event::Data { .. } => unreachable!("data"),
                    }
                },
            };
            if unsafe { store.expire(readyset, native, now, &mut events) }.is_break() {
                break 'service;
            }
            let mut released = mem::take(&mut store.io.egress_released);
            loop {
                if !released && let Some(plane) = store.io.work.next(readyset, native) {
                    match plane {
                        Kind::Protocol => {
                            let Some(mut ready) = native.ready() else {
                                break;
                            };
                            if let Some((key, data, boundary)) = ready.data_stream() {
                                if let Some(entry) = store.rows.entry(key) {
                                    if events.permit().is_none() {
                                        break;
                                    }
                                    let data = unsafe { data.as_ptr().read() };
                                    let native = unsafe { ready.finish_data(key, boundary) };
                                    unsafe {
                                        Store::data(
                                            &mut store.io,
                                            entry,
                                            readyset,
                                            native,
                                            limits,
                                            data,
                                            boundary,
                                        );
                                    }
                                } else if unsafe {
                                    book.data_ready(
                                        ready,
                                        key,
                                        data,
                                        boundary,
                                        &mut events,
                                        core.as_mut(),
                                        registry,
                                        index,
                                        http,
                                        turn,
                                    )
                                }
                                .is_break()
                                {
                                    break;
                                }
                            } else {
                                if events.permit().is_none() {
                                    break;
                                }
                                if M::ENABLED
                                    && let Some(cause) = ready.rejection()
                                {
                                    turn.mode.diagnostic(cause);
                                }
                                match drain::Ready::take(ready) {
                                    Event::Head { message, head } => {
                                        let key = message.key();
                                        if Bank::<G>::is_request(head.fields()) {
                                            unsafe {
                                                store.initial::<G, _, _, _>(
                                                    readyset,
                                                    native,
                                                    limits,
                                                    now,
                                                    key,
                                                    message.boundary(),
                                                    head.into_parts().0,
                                                    turn.owner,
                                                    turn.report,
                                                )
                                            }
                                            .map_err(app::Error::Application)?;
                                        } else {
                                            turn.mode.observe(life::Event::ExchangeOpened(
                                                exchange::Id::new(turn.owner, key),
                                            ));
                                            if let ControlFlow::Break(code) =
                                                core.as_mut().begin_prefix(
                                                    head,
                                                    book,
                                                    native,
                                                    key,
                                                    message.boundary(),
                                                    registry,
                                                    index,
                                                    http,
                                                    turn,
                                                )?
                                            {
                                                book.rejected(
                                                    native,
                                                    core.as_mut(),
                                                    registry,
                                                    index,
                                                    turn.owner,
                                                    key,
                                                    code,
                                                    turn.mode,
                                                );
                                            }
                                        }
                                    }
                                    Event::Trailers { message, head } => {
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
                                        } else {
                                            book.trailers(
                                                native,
                                                message.key(),
                                                message.boundary(),
                                                core.as_mut(),
                                                registry,
                                                index,
                                                http,
                                                turn,
                                            );
                                            drop(head);
                                        }
                                    }
                                    Event::Reset {
                                        stream,
                                        reason,
                                        retired,
                                    } => {
                                        if let Some(entry) = store.rows.entry(stream) {
                                            if let Some(write) = retired {
                                                write.release(
                                                    turn.mode,
                                                    turn.owner,
                                                    cause::Staging::PeerRetired,
                                                );
                                            }
                                            unsafe {
                                                Store::discard(
                                                    &mut store.io,
                                                    entry,
                                                    readyset,
                                                    native,
                                                )
                                            };
                                        } else {
                                            book.peer_reset(
                                                native,
                                                stream,
                                                ErrorCode::from_reason(reason),
                                                retired,
                                                core.as_mut(),
                                                registry,
                                                index,
                                                turn.owner,
                                                turn.mode,
                                            );
                                        }
                                    }
                                    Event::Retired(write) => write.release(
                                        turn.mode,
                                        turn.owner,
                                        cause::Staging::PeerRetired,
                                    ),
                                    Event::Established => turn
                                        .mode
                                        .observe(life::Event::SessionEstablished(turn.owner)),
                                    Event::Control => {}
                                    Event::Data { .. } => unreachable!("data"),
                                }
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
                    let http = unsafe { book.parts_mut() }.0.wake(wake);
                    if store.rows.wake(wake) != 0 || http != 0 {
                        turn.wake.wake();
                    }
                }
                unsafe { store.egress(readyset, native, turn.owner, turn.report, released) };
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
        progress.merge(events.finish());
        graph.after::<_, _, _, true, RETRY>(
            core,
            book,
            registry,
            index,
            native,
            http,
            turn,
            driver,
            &mut progress,
        );
        self.wake(book, native, turn.wake);
        Ok(progress)
    }
}
