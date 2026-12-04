use crate::server::task::response::Deadline;
use crate::{
    ServerRole,
    conn::{DataBlock, event, machine::ready},
    frame::numbers,
    server::{
        self,
        app::Response,
        response,
        state::Projection,
        task::{
            self, Connection, identify,
            timers::{self, Due, Transitions},
            works,
        },
    },
    stream,
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::{
    alloc,
    buffer::{resident, storage::Shared},
    depot::{array::Index, capacity},
};
use sark_core::{
    body::credit,
    deadline,
    life::{self, Mode, Observer, audit, exchange},
    manifold::{
        schedule::{Occupied, Runtime},
        server::drain::Events,
        stream::Boundary,
    },
};
use sark_http::{field::metadata::section::rules, owner::cause, payload::response::status::Code};
use std::{ops::ControlFlow, pin::Pin, ptr::NonNull};

pub struct Requests<I, const N: usize> {
    pub(in crate::server) requests: Runtime<stream::Key, I, DataBlock, N>,
    pub(in crate::server) body_credit: credit::raw::Account,
}

impl<I, const N: usize> Requests<I, N> {
    pub(in crate::server) fn flow_wakes<'d, F: rules::Policy, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, F, E>,
    ) {
        while let Some(wake) = native.poll_wake() {
            self.requests.wake(wake);
        }
    }

    pub fn try_new(capacity: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            requests: Runtime::try_bounded(capacity, capacity)?,
            body_credit: credit::raw::Account::new(),
        })
    }

    pub fn parts(
        &self,
    ) -> (
        &Runtime<stream::Key, I, DataBlock, N>,
        &credit::raw::Account,
    ) {
        (&self.requests, &self.body_credit)
    }

    /// # Safety
    /// Keep the original row store and credit authority paired.
    pub unsafe fn parts_mut(
        &mut self,
    ) -> (
        &mut Runtime<stream::Key, I, DataBlock, N>,
        &mut credit::raw::Account,
    ) {
        (&mut self.requests, &mut self.body_credit)
    }

    pub fn close<'d, ID: Identity + 'd, F, M>(
        &mut self,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: task::raw::Incoming<'d>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
    {
        if let Some(ready) = carrier.next() {
            let write = match ready.get() {
                event::Event::EgressRetired { write } => Some(*write),
                event::Event::StreamReset {
                    retired,
                    validation: cause,
                    ..
                } => {
                    if let Some(cause) = cause {
                        M::diagnostic(mode, cause);
                    }
                    *retired
                }
                _ => None,
            };
            ready.discard();
            if let Some(write) = write {
                write.release(mode, owner, cause::Staging::PeerRetired);
            }
        }
        if !self.requests.is_empty() {
            for at in 0..self.requests.capacity() {
                let Some(entry) = self.requests.entry_at_mut(at) else {
                    continue;
                };
                let key = entry.key();
                unsafe {
                    response::raw::entry::<_, _, _, _, N, false, true>(
                        entry.into_inner(),
                        &mut self.body_credit,
                        carrier,
                        owner,
                        key,
                        mode,
                        numbers::ErrorCode::NoError,
                    );
                }
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
            }
        }
        carrier.transfer().discard(owner, mode);
    }
}

impl<I> Requests<I, 9> {
    pub fn retired<'d, ID: Identity + 'd, R, F, M>(
        &self,
        index: &R::Index,
        carrier: &Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
    {
        let Some(observer) = mode.observer() else {
            return;
        };
        let count = R::task_count(index);
        let held = self.body_credit.retained();
        let empty = self.requests.is_empty();
        let req_ok = empty && count == 0;
        let res_ok = empty && carrier.queued() == 0;
        Observer::audit(
            observer,
            owner,
            audit::Snapshot::default()
                .request(
                    self.requests.len(),
                    held.bytes(),
                    held.chunks().into_raw() as usize,
                    usize::from(!self.requests.is_vacant(Index::<9>::at::<7>())),
                )
                .owner_bytes(usize::from(!req_ok))
                .owners(usize::from(!req_ok))
                .task(count, count, 0)
                .streams(0, 0, usize::from(count != 0))
                .wire_bytes(0)
                .stage_bytes(usize::from(!res_ok)),
        );
        Observer::observe(observer, life::Event::SessionClosed(owner));
    }

    pub fn reject_head<'d, ID, R, Tag: Copy, F, M>(
        &mut self,
        router: Pin<&mut R>,
        conn: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        boundary: Boundary,
        code: Code,
        tag: Tag,
        limits: &server::Config,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(exchange::Id::new(owner, key)));
        }
        if let Err(code) = unsafe {
            response::raw::Status::<Tag>::queue::<_, conn::Id<'d, ID>, _, _, _, 9, true>(
                &mut self.requests,
                conn,
                key,
                limits.max_outbound_bytes,
                code,
                tag,
                mode,
            )
        } {
            self.rejected(conn, router, tasks, index, owner, key, code, mode);
        }
    }

    pub fn expire<'d, ID: Identity + 'd, R, M, D, F>(
        &mut self,
        router: Pin<&mut R>,
        tasks: &mut R::Registry,
        conn: conn::Id<'d, ID>,
        index: &mut R::Index,
        carrier: &mut Connection<'d, F>,
        mode: &mut Projection<'_, 'd, M, D>,
    ) -> Deadline
    where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
        D: timers::Policy<'d>,
        F: rules::Policy,
    {
        let due = match mode.poll_due() {
            deadline::Poll::Idle => return Deadline::Ready,
            deadline::Poll::Renewed => return Deadline::Wake,
            deadline::Poll::Expired(due) => due,
        };
        match due {
            Due::Exchange { key, phase } => {
                let xchg = identify(conn, key);
                let mut expiry = None;
                if let Some(task) = R::take_task(tasks, index, key) {
                    expiry = Some(xchg.begin_expiry(mode, phase));
                    R::cancel(router, task, xchg, mode);
                }
                match self.requests.entry(key) {
                    Some(entry) => {
                        if expiry.is_none() {
                            expiry = Some(xchg.begin_expiry(mode, phase));
                        }
                        unsafe {
                            response::raw::entry::<_, _, _, _, 9, true, false>(
                                entry.into_inner(),
                                &mut self.body_credit,
                                carrier,
                                conn,
                                key,
                                mode,
                                numbers::ErrorCode::Cancel,
                            );
                        }
                    }
                    None => {
                        let done = if expiry.is_some() {
                            carrier.streams().retire(key, numbers::ErrorCode::Cancel)
                        } else {
                            if let Some(observer) = mode.observer() {
                                Transitions::cancel(observer, key);
                            }
                            carrier
                                .streams()
                                .cancel_input(key, numbers::ErrorCode::Cancel)
                        };
                        if let Some(write) = done {
                            write.release(mode, conn, cause::Staging::Reset);
                        }
                    }
                }
                if let Some(expiry) = expiry {
                    expiry.finish(mode);
                }
                Deadline::Expired
            }
            Due::Critical => Deadline::Critical,
        }
    }

    /// # Safety
    /// The key, pointer and boundary came from this unchanged ready loan.
    pub unsafe fn data_ready<'d, ID, R, F, M, P>(
        &mut self,
        ready: ready::raw::Incoming<
            '_,
            'd,
            ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            event::Retirement,
        >,
        key: stream::Key,
        data: NonNull<event::raw::DataPayload<'d>>,
        boundary: Boundary,
        events: &mut Events<'_, 'd>,
        core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) -> ControlFlow<()>
    where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        let row = self.requests.entry(key).map(Occupied::into_inner);
        if row
            .as_ref()
            .is_some_and(|row| row.lane() == Some(Index::<9>::at::<7>()))
            || events.permit().is_none()
        {
            return ControlFlow::Break(());
        }
        let data = unsafe { data.as_ptr().read() };
        let native =
            unsafe { ready.finish::<false>(matches!(boundary, Boundary::End).then_some(key)) };
        if let Some(row) = row {
            let control = works::receive::<_, _, _, _, _, 9, 1, true>(
                row,
                &mut self.body_credit,
                native,
                [data],
                boundary,
                core,
                registry,
                index,
                limits,
                turn,
            );
            self.requests.account(control);
        } else {
            data.discard();
        }
        ControlFlow::Continue(())
    }

    pub fn trailers<'d, ID, R, F, M, P>(
        &mut self,
        native: &mut Connection<'d, F>,
        key: stream::Key,
        boundary: Boundary,
        core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        limits: &server::Config,
        turn: &mut task::raw::Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
    {
        if matches!(boundary, Boundary::End)
            && let Some(row) = self.requests.entry(key)
        {
            turn.mode
                .observe(life::Event::InputFinished(exchange::Id::new(
                    turn.owner, key,
                )));
            let control = works::receive::<_, _, _, _, _, 9, 0, true>(
                row.into_inner(),
                &mut self.body_credit,
                native,
                [],
                Boundary::End,
                core,
                registry,
                index,
                limits,
                turn,
            );
            self.requests.account(control);
        }
    }

    pub fn peer_reset<'d, ID, R, F, M>(
        &mut self,
        native: &mut Connection<'d, F>,
        key: stream::Key,
        code: numbers::ErrorCode,
        retired: Option<event::Retirement>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        if let Some(observer) = mode.observer() {
            observer.cancel(key);
        }
        if let Some(write) = retired {
            write.release(mode, owner, cause::Staging::PeerRetired);
        }
        let call = exchange::Id::new(owner, key);
        let mut active = false;
        if let Some(row) = self.requests.entry(key) {
            unsafe {
                response::raw::entry::<_, _, _, _, 9, false, false>(
                    row.into_inner(),
                    &mut self.body_credit,
                    native,
                    owner,
                    key,
                    mode,
                    code,
                );
            }
            active = true;
        }
        if let Some(task) = R::take_task(registry, index, key) {
            core.as_mut().cancel(task, call, mode);
            active = true;
        }
        if active {
            call.retire(mode, life::Outcome::Cancelled);
        }
    }

    pub fn rejected<'d, ID, R, F, M>(
        &mut self,
        native: &mut Connection<'d, F>,
        mut core: Pin<&mut R>,
        registry: &mut R::Registry,
        index: &mut R::Index,
        owner: conn::Id<'d, ID>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
    {
        task::raw::retire(
            &mut self.requests,
            &mut self.body_credit,
            native,
            owner,
            key,
            mode,
            code,
        );
        let call = exchange::Id::new(owner, key);
        if let Some(task) = R::take_task(registry, index, key) {
            core.as_mut().cancel(task, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }
}
