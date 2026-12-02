use crate::{
    conn::{self, event, machine},
    server::{
        self, app as semantic, runtime,
        task::{Inputs, RequestTypes, registry},
    },
    stream,
};
use core::{mem::ManuallyDrop, ops::ControlFlow, pin};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{app, ready},
    },
    manifold::network::listener::conn::Id,
};
use o3::{
    alloc,
    buffer::resident,
    depot::{array::Index, capacity},
};
use sark_core::{
    body::credit,
    life::{self, audit},
    manifold::{
        schedule,
        server::{Connection as _, Event, drain},
        stream::Boundary,
    },
};
use sark_http::{field::metadata::section::rules, owner::cause};

type Connection<'d, F, E> = machine::Connection<
    'd,
    crate::ServerRole,
    F,
    o3::buffer::storage::Shared<resident::State<'d>>,
    rules::RejectPush,
    E,
>;

pub struct Requests<'d, R: RequestTypes<'d>, const N: usize> {
    pub(in crate::server) requests:
        schedule::Runtime<stream::Key, <R as RequestTypes<'d>>::Incoming, conn::DataBlock, N>,
    pub(in crate::server) body_credit: credit::raw::Account,
}

impl<'d, R: RequestTypes<'d>, const N: usize> Requests<'d, R, N> {
    pub(in crate::server) fn try_new(domain: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            requests: schedule::Runtime::try_bounded(domain, domain)?,
            body_credit: credit::raw::Account::new(),
        })
    }

    /// # Safety
    /// These original sibling stores stay together for every credited row.
    pub unsafe fn parts(
        &mut self,
    ) -> (
        &mut schedule::Runtime<stream::Key, R::Incoming, conn::DataBlock, N>,
        &mut credit::raw::Account,
    ) {
        (&mut self.requests, &mut self.body_credit)
    }

    pub(in crate::server) fn receive<F, E, C: Copy, M, P, B, const DATA: usize>(
        selected: schedule::Entry<'_, stream::Key, R::Incoming, N>,
        account: &mut credit::raw::Account,
        connection: &mut Connection<'d, F, E>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: super::Transitions<C>,
        B: RowSelect<'d, R, F, E, C, M, P, N>,
    {
        account.scope(|mut ledger| {
            let mut selected = ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *connection) };
            bindings.data(
                input,
                &mut ledger,
                unsafe { protocol.as_mut_ptr().as_mut() },
                data,
                boundary,
                owner,
                limits,
                mode,
                report,
            )
        })
    }

    pub(in crate::server) fn pump<F, E, C: Copy, M, P, B, const ROUND: bool>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        work: app::Work<'_, 'd>,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::Report
    where
        F: rules::Policy,
        E: event::Evidence,
        M: super::Transitions<C>,
        B: RowSelect<'d, R, F, E, C, M, P, N>,
    {
        let mut round = self.requests.round::<ROUND>();
        while let Some((entry, advance)) = round.next() {
            if connection.output().len() >= limits.max_outbound_bytes {
                break;
            }
            let Some(_permit) = work.permit() else {
                break;
            };
            let turn = self.body_credit.scope(|mut ledger| {
                let mut entry = ManuallyDrop::new(entry);
                let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
                let mut protocol = unsafe { ledger.bind_mut(&mut *connection) };
                unsafe {
                    bindings.select::<_, 0>(
                        input,
                        &mut ledger,
                        protocol.as_mut_ptr().as_mut(),
                        owner,
                        limits,
                        mode,
                        report,
                    )
                }
            });
            advance.account(turn);
        }
        round.finish().1
    }

    pub(in crate::server) fn wake(&mut self, wake: schedule::Wake<stream::Key>) -> bool {
        self.requests.wake(wake) != 0
    }

    pub(in crate::server) fn released(&mut self) {
        self.requests.wake_egress();
    }

    pub(in crate::server) fn has_ready(&self) -> bool {
        self.requests.has_runnable()
    }
    pub(in crate::server) fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 9> {
    pub(in crate::server) fn build<F, E, C: Copy, M, P, B>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        M: super::Transitions<C>,
        B: RowSelect<'d, R, F, E, C, M, P, 9>,
    {
        self.lane::<F, E, C, M, P, B, 7>(connection, owner, bindings, limits, mode, report);
    }

    pub(in crate::server) fn admit<F, E, C: Copy, M, P, B>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        M: super::Transitions<C>,
        B: RowSelect<'d, R, F, E, C, M, P, 9>,
    {
        if connection.streams().headers().is_ready() {
            self.lane::<F, E, C, M, P, B, 8>(connection, owner, bindings, limits, mode, report);
        }
    }

    fn lane<F, E, C: Copy, M, P, B, const LANE: usize>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        owner: C,
        bindings: &mut B,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) where
        F: rules::Policy,
        E: event::Evidence,
        M: super::Transitions<C>,
        B: RowSelect<'d, R, F, E, C, M, P, 9>,
    {
        let Some(selected) = self.requests.front(Index::<9>::at::<LANE>()) else {
            return;
        };
        let turn = self.body_credit.scope(|mut ledger| {
            let mut selected = ManuallyDrop::new(selected);
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut protocol = unsafe { ledger.bind_mut(&mut *connection) };
            unsafe {
                bindings.select::<_, LANE>(
                    input,
                    &mut ledger,
                    protocol.as_mut_ptr().as_mut(),
                    owner,
                    limits,
                    mode,
                    report,
                )
            }
        });
        self.requests.account(turn);
    }
}

type Selected<'value, 'row, I, O, const N: usize> =
    credit::raw::Loan<o3::mem::slot::Occupied<'value, schedule::Entry<'row, stream::Key, I, N>>, O>;

pub(in crate::server) unsafe trait RowSelect<'d, R, F, E, C: Copy, M, P, const N: usize>
where
    R: RequestTypes<'d>,
    F: rules::Policy,
    E: event::Evidence,
    M: super::Transitions<C>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, N>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, F, E>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock>;

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, N>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, F, E>,
        owner: C,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock>;
}

unsafe impl<'d, R, E, C: Copy, P>
    RowSelect<'d, R, R::Plan, E, C, sark_core::life::mode::Disabled, P, 7> for &R
where
    R: super::SyncCases<'d>,
    E: event::Evidence,
    P: server::app::Diagnostic<core::convert::Infallible, C>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 7>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, R::Plan, E>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        _: C,
        limits: server::Config,
        _: &mut sark_core::life::mode::Disabled,
        _: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        R::data(self, input, ledger, connection, data, boundary, limits)
    }

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 7>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, R::Plan, E>,
        owner: C,
        limits: server::Config,
        _: &mut sark_core::life::mode::Disabled,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        unsafe { R::select(self, input, ledger, connection, owner, limits, report) }
    }
}

unsafe impl<'d, ID, R, F, M, P>
    RowSelect<
        'd,
        R,
        F,
        event::Retirement,
        dope::manifold::network::listener::conn::Id<'d, ID>,
        M,
        P,
        9,
    >
    for (
        core::pin::Pin<&mut R>,
        &mut super::registry::Table,
        &mut super::registry::Index<<R as super::Worker<'d, ID>>::Task>,
        dope::core::driver::schedule::ready::Target<'d>,
    )
where
    ID: dope::core::driver::route::Identity + 'd,
    R: super::TaskCases<'d, ID>,
    F: rules::Policy,
    M: super::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
    P: server::app::Response<dope::manifold::network::listener::conn::Id<'d, ID>>,
{
    fn data<O: credit::Origin, const DATA: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 9>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, F, event::Retirement>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        R::data(
            self.0.as_mut(),
            input,
            ledger,
            connection,
            data,
            boundary,
            owner,
            self.3,
            self.1,
            self.2,
            limits,
            mode,
            report,
        )
    }

    unsafe fn select<O: credit::Origin, const LANE: usize>(
        &mut self,
        input: Selected<'_, '_, R::Incoming, O, 9>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        connection: &mut Connection<'d, F, event::Retirement>,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        limits: server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        unsafe {
            R::select::<O, F, M, P, LANE>(
                self.0.as_mut(),
                input,
                ledger,
                connection,
                owner,
                self.3,
                self.1,
                self.2,
                limits,
                mode,
                report,
            )
        }
    }
}

impl<'d, R: RequestTypes<'d>, const N: usize> Requests<'d, R, N> {
    pub(in crate::server) fn flow_wakes<F: rules::Policy, E: event::Evidence>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
    ) {
        while let Some(wake) = connection.flow().poll_wake() {
            self.requests.wake(wake);
        }
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 7> {
    pub(in crate::server) unsafe fn close_selected<F: rules::Policy, E: event::Evidence>(
        selected: schedule::Entry<'_, stream::Key, R::Incoming, 7>,
        account: &mut credit::raw::Account,
        connection: &mut Connection<'d, F, E>,
    ) -> Result<(), server::payload::Error> {
        let mut selected = ManuallyDrop::new(selected);
        account.scope(|mut ledger| {
            let mut input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut metadata = input.as_mut_ptr();
            let entry = unsafe { metadata.as_mut() };
            let key = entry.key();
            let pointer = core::ptr::NonNull::from(entry.get_mut());
            let value = unsafe { input.project(pointer) };
            let vacant = unsafe { metadata.as_ptr().read() }.into_uninit();
            let result = R::Incoming::reset::<_, _, _, _, _, false, false>(
                value,
                &mut ledger,
                connection,
                (),
                key,
                &mut sark_core::life::mode::Disabled,
                crate::frame::numbers::ErrorCode::NoError,
            );
            drop(vacant);
            result
        })
    }

    pub(in crate::server) fn reset_sync<F: rules::Policy, E: event::Evidence>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        key: stream::Key,
        error: crate::frame::numbers::ErrorCode,
    ) {
        let error = if let Some(entry) = self.requests.entry(key) {
            match unsafe {
                Self::close_selected(entry.into_inner(), &mut self.body_credit, connection)
            } {
                Ok(()) => error,
                Err(error) => error.code(),
            }
        } else {
            error
        };
        connection.streams().cancel(key, error);
    }

    pub unsafe fn status_sync<Tag: Copy, F: rules::Policy, E: event::Evidence>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
        key: stream::Key,
        status: sark_http::payload::response::status::Code,
        tag: Tag,
        limits: server::Config,
    ) {
        if let Err(code) = unsafe {
            super::app::drive::queue_status::<_, Tag, _, _, _, _, 7, false>(
                &mut self.requests,
                connection,
                (),
                key,
                limits.max_outbound_bytes,
                status,
                tag,
                &mut sark_core::life::mode::Disabled,
            )
        } {
            self.reset_sync(connection, key, code);
        }
    }

    pub(in crate::server) fn clear_sync<F: rules::Policy, E: event::Evidence>(
        &mut self,
        connection: &mut Connection<'d, F, E>,
    ) {
        if !self.requests.is_empty() {
            for index in 0..self.requests.capacity() {
                let Some(key) = self.requests.key_at(index) else {
                    continue;
                };
                if let Some(entry) = self.requests.entry(key) {
                    if let Err(error) = unsafe {
                        Self::close_selected(entry.into_inner(), &mut self.body_credit, connection)
                    } {
                        connection.streams().cancel(key, error.code());
                    }
                }
            }
        }
        self.requests.clear();
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 9> {
    pub(in crate::server) fn can_admit<F: rules::Policy>(
        &self,
        connection: &mut Connection<'d, F, event::Retirement>,
    ) -> bool {
        !self.requests.is_vacant(Index::<9>::at::<8>()) && connection.streams().headers().is_ready()
    }

    pub(in crate::server) fn retire_row<C: Copy, F, M, const LOCAL: bool, const CLOSED: bool>(
        &mut self,
        connection: &mut Connection<'d, F, event::Retirement>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: crate::frame::numbers::ErrorCode,
    ) -> bool
    where
        F: rules::Policy,
        M: sark_core::life::Mode<C, stream::Key>,
    {
        match self.requests.entry(key) {
            Some(entry) => {
                unsafe {
                    server::response::raw::entry::<_, _, _, _, 9, LOCAL, CLOSED>(
                        entry.into_inner(),
                        &mut self.body_credit,
                        connection,
                        owner,
                        key,
                        mode,
                        code,
                    )
                };
                true
            }
            None => {
                if LOCAL {
                    server::response::raw::retire::<_, _, _, _, true, CLOSED>(
                        connection, owner, key, mode, code,
                    );
                }
                false
            }
        }
    }

    pub fn reset<ID, F, M>(
        &mut self,
        router: core::pin::Pin<&mut R>,
        connection: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut super::registry::Table,
        index: &mut super::registry::Index<<R as super::Worker<'d, ID>>::Task>,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        key: stream::Key,
        code: crate::frame::numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: dope::core::driver::route::Identity + 'd,
        R: super::Worker<'d, ID>,
        F: rules::Policy,
        M: super::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        self.retire_row::<_, _, _, true, false>(connection, owner, key, mode, code);
        Self::cancel_binding(router, tasks, index, owner, key, mode);
    }

    pub fn reset_released<ID, F, M>(
        router: core::pin::Pin<&mut R>,
        connection: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut super::registry::Table,
        index: &mut super::registry::Index<<R as super::Worker<'d, ID>>::Task>,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        key: stream::Key,
        code: crate::frame::numbers::ErrorCode,
        mode: &mut M,
    ) where
        ID: dope::core::driver::route::Identity + 'd,
        R: super::Worker<'d, ID>,
        F: rules::Policy,
        M: super::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        server::response::raw::retire::<_, _, _, _, true, false>(
            connection, owner, key, mode, code,
        );
        Self::cancel_binding(router, tasks, index, owner, key, mode);
    }

    fn cancel_binding<ID, M>(
        mut router: core::pin::Pin<&mut R>,
        tasks: &mut super::registry::Table,
        index: &mut super::registry::Index<<R as super::Worker<'d, ID>>::Task>,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        key: stream::Key,
        mode: &mut M,
    ) where
        ID: dope::core::driver::route::Identity + 'd,
        R: super::Worker<'d, ID>,
        M: super::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        let call = super::identify(owner, key);
        if let Some(task) = tasks.take_stream(index, key) {
            if R::cancel(router.as_mut(), task) {
                mode.observe(sark_core::life::Event::TaskCancelled(call));
            }
        }
        call.retire(mode, sark_core::life::Outcome::Rejected);
    }

    pub fn reject_head<ID, Tag: Copy, F, M>(
        &mut self,
        router: core::pin::Pin<&mut R>,
        connection: &mut Connection<'d, F, event::Retirement>,
        tasks: &mut super::registry::Table,
        index: &mut super::registry::Index<<R as super::Worker<'d, ID>>::Task>,
        owner: dope::manifold::network::listener::conn::Id<'d, ID>,
        key: stream::Key,
        boundary: Boundary,
        code: sark_http::payload::response::status::Code,
        tag: Tag,
        limits: server::Config,
        mode: &mut M,
    ) where
        ID: dope::core::driver::route::Identity + 'd,
        R: super::Worker<'d, ID>,
        F: rules::Policy,
        M: super::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        if matches!(boundary, Boundary::End) {
            mode.observe(sark_core::life::Event::InputFinished(super::identify(
                owner, key,
            )));
        }
        if let Err(code) = unsafe {
            super::app::drive::queue_status::<_, Tag, _, _, _, _, 9, true>(
                &mut self.requests,
                connection,
                owner,
                key,
                limits.max_outbound_bytes,
                code,
                tag,
                mode,
            )
        } {
            self.reset(router, connection, tasks, index, owner, key, code, mode);
        }
    }
}

pub(in crate::server) fn wakes<'d, ID: Identity + 'd, R, A, G>(
    requests: &mut Requests<'d, R, 9>,
    connection: &mut runtime::Connection<'d, A, event::Retirement, G>,
    parent: ready::Target<'d>,
    state: &mut A::State,
) where
    R: super::TaskCases<'d, ID>,
    A: semantic::Select<'d, R, G>,
{
    if !A::ENABLED {
        return;
    }
    while let Some(wake) = connection.flow().poll_wake() {
        let http = requests.requests.wake(wake) != 0;
        if A::wake(state, wake) || http {
            parent.wake();
        }
    }
}

impl<'d, R: RequestTypes<'d>> Requests<'d, R, 9> {
    pub(in crate::server) fn batch<ID, M, A, G, P>(
        &mut self,
        mut router: pin::Pin<&mut R>,
        connection: &mut runtime::Connection<'d, A, event::Retirement, G>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<<R as super::Worker<'d, ID>>::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut semantic::Turn<'_, '_, 'd, Id<'d, ID>>,
        report: &mut P,
    ) -> drain::Progress
    where
        ID: Identity + 'd,
        R: super::TaskCases<'d, ID>,
        M: super::Transitions<Id<'d, ID>>,
        A: semantic::Select<'d, R, G>,
        P: semantic::Response<Id<'d, ID>>,
    {
        let work = turn.work();
        let (progress, published) = {
            let mut completion = super::app::handoffs::Completion {
                tasks,
                connection: turn.owner(),
                state: self,
                carrier: connection,
                task_index: index,
                mode,
                report,
                limits,
            };
            R::drive_tasks(router.as_mut(), &mut completion, work, turn.driver())
        };
        if published {
            if !A::ENABLED {
                self.flow_wakes(connection);
            }
            let mut bindings = (router, tasks, index, turn.wake());
            self.pump::<_, _, _, _, _, _, true>(
                connection,
                turn.owner(),
                &mut bindings,
                limits,
                work,
                mode,
                report,
            );
        }
        progress
    }

    pub(in crate::server) fn audit<F: rules::Policy>(
        &self,
        connection: &Connection<'d, F, event::Retirement>,
        tasks: usize,
        empty: bool,
    ) -> audit::Snapshot {
        let held = self.body_credit.retained();
        let req_ok = self.requests.is_empty() && tasks == 0 && empty;
        let res_ok = self.requests.is_empty() && connection.output().is_empty();
        audit::Snapshot::default()
            .request(
                self.requests.len(),
                held.bytes(),
                held.chunks().into_raw() as usize,
                usize::from(!self.requests.is_vacant(Index::<9>::at::<7>())),
            )
            .owner_bytes(usize::from(!req_ok))
            .owners(usize::from(!req_ok))
            .task(tasks, tasks, 0)
            .streams(0, 0, usize::from(!empty))
            .wire_bytes(0)
            .stage_bytes(usize::from(!res_ok))
    }

    pub(in crate::server) fn event<ID, M, A, G, P>(
        &mut self,
        mut router: pin::Pin<&mut R>,
        connection: &mut runtime::Connection<'d, A, event::Retirement, G>,
        event: Event<'d, runtime::Connection<'d, A, event::Retirement, G>>,
        tasks: &mut registry::Table,
        index: &mut registry::Index<<R as super::Worker<'d, ID>>::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut semantic::Turn<'_, '_, 'd, Id<'d, ID>>,
        report: &mut P,
    ) -> Result<(), conn::Error>
    where
        ID: Identity + 'd,
        R: super::TaskCases<'d, ID>,
        M: super::Transitions<Id<'d, ID>>,
        A: semantic::Select<'d, R, G>,
        P: semantic::Response<Id<'d, ID>>,
    {
        use sark_core::manifold::stream::Message as _;
        let owner = turn.owner();
        match event {
            Event::Head { message, head } => {
                let key = message.key();
                mode.observe(life::Event::ExchangeOpened(super::identify(owner, key)));
                if let core::ops::ControlFlow::Break(code) = A::begin(
                    router.as_mut(),
                    head,
                    self,
                    tasks,
                    index,
                    mode,
                    limits,
                    turn,
                    connection,
                    key,
                    message.boundary(),
                    report,
                )? {
                    self.reset(router, connection, tasks, index, owner, key, code, mode);
                }
            }
            Event::Trailers { message, head } => {
                if matches!(message.boundary(), Boundary::End) {
                    let key = message.key();
                    if let Some(selected) = self.requests.entry(key) {
                        mode.observe(life::Event::InputFinished(super::identify(owner, key)));
                        let control = Self::receive(
                            selected.into_inner(),
                            &mut self.body_credit,
                            connection,
                            [],
                            Boundary::End,
                            owner,
                            &mut (router.as_mut(), &mut *tasks, &mut *index, turn.wake()),
                            limits,
                            mode,
                            report,
                        );
                        self.requests.account(control);
                    }
                }
                drop(head);
            }
            Event::Data { message, data } => {
                let key = message.key();
                let Some(selected) = self.requests.entry(key) else {
                    data.discard();
                    return Ok(());
                };
                let control = Self::receive(
                    selected.into_inner(),
                    &mut self.body_credit,
                    connection,
                    [data],
                    message.boundary(),
                    owner,
                    &mut (router.as_mut(), &mut *tasks, &mut *index, turn.wake()),
                    limits,
                    mode,
                    report,
                );
                self.requests.account(control);
            }
            Event::Retired(write) => {
                super::release_retired(mode, owner, write, cause::Staging::PeerRetired);
            }
            Event::Reset {
                stream,
                reason,
                retired,
            } => {
                mode.cancel(stream);
                if let Some(write) = retired {
                    super::release_retired(mode, owner, write, cause::Staging::PeerRetired);
                }
                let call = super::identify(owner, stream);
                let mut retired = self.retire_row::<_, _, _, false, false>(
                    connection,
                    owner,
                    stream,
                    mode,
                    crate::frame::numbers::ErrorCode::from_reason(reason),
                );
                if let Some(task) = tasks.take_stream(index, stream) {
                    retired = true;
                    if R::cancel(router.as_mut(), task) {
                        mode.observe(life::Event::TaskCancelled(call));
                    }
                }
                if retired {
                    call.retire(mode, life::Outcome::Cancelled);
                }
            }
            Event::Established => mode.observe(life::Event::SessionEstablished(owner)),
            Event::Control => {}
        }
        Ok(())
    }

    pub(in crate::server) fn close<ID, M, F>(
        &mut self,
        connection: &mut Connection<'d, F, event::Retirement>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        F: rules::Policy,
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        while let Some(ready) = connection.ready() {
            if let Some(cause) = ready.rejection() {
                life::Mode::diagnostic(mode, cause);
            }
            let event = drain::Ready::take(ready);
            let write = match event {
                Event::Retired(write) => Some(write),
                Event::Reset { retired: write, .. } => write,
                _ => None,
            };
            if let Some(write) = write {
                super::release_retired(mode, owner, write, cause::Staging::PeerRetired);
            }
        }
        if !self.requests.is_empty() {
            for index in 0..self.requests.capacity() {
                let Some(entry) = self.requests.entry_at_mut(index) else {
                    continue;
                };
                let stream = entry.key();
                unsafe {
                    server::response::raw::entry::<_, _, _, _, 9, false, true>(
                        entry.into_inner(),
                        &mut self.body_credit,
                        connection,
                        owner,
                        stream,
                        mode,
                        crate::frame::numbers::ErrorCode::NoError,
                    );
                }
                super::identify(owner, stream).retire(mode, life::Outcome::Cancelled);
            }
        }
        connection.transfer().discard(owner, mode);
    }
}

impl<'a, 'work, 'd, ID, R, Q, A, P, G> crate::server::runtime::input::Drain<'d>
    for crate::server::runtime::input::Read<
        'a,
        'work,
        'd,
        A,
        event::Retirement,
        Id<'d, ID>,
        (
            pin::Pin<&mut R>,
            &mut registry::Table,
            &mut registry::Index<R::Task>,
            &mut Requests<'d, R, 9>,
            &mut Q,
            server::Config,
        ),
        P,
        G,
    >
where
    ID: Identity + 'd,
    R: super::TaskCases<'d, ID>,
    Q: super::Transitions<Id<'d, ID>>,
    A: server::app::Select<'d, R, G>,
    P: server::app::Diagnostic<A::Failure, Id<'d, ID>>,
{
    type App = A;
    type Router = G;
    type Evidence = event::Retirement;

    fn next<S: crate::server::runtime::Calls>(
        &mut self,
        events: &mut drain::Events<'_, 'd>,
        calls: S,
    ) -> Result<
        ControlFlow<
            (),
            Option<
                crate::server::runtime::Event<
                    'd,
                    crate::server::runtime::Connection<'d, A, event::Retirement, G>,
                    S::Entry,
                >,
            >,
        >,
        conn::Error,
    > {
        use crate::server::runtime::Event as Selected;
        use sark_core::{life::Observer as _, manifold::stream::Message as _};
        let (router, tasks, index, requests, mode, limits) = &mut *self.http;
        let (tasks, index, requests, mode, limits) = (
            &mut **tasks,
            &mut **index,
            &mut **requests,
            &mut **mode,
            *limits,
        );
        let Some(mut ready) = self.connection.ready() else {
            return Ok(ControlFlow::Break(()));
        };
        if let Some((key, data, boundary)) = ready.data_stream() {
            if let Some(selected) = calls.entry(key) {
                if events.permit().is_none() {
                    return Ok(ControlFlow::Break(()));
                }
                let _ = mode.observer();
                let data = unsafe { ready.take_data(key, data, boundary) };
                return Ok(ControlFlow::Continue(Some(Selected::Data {
                    selected,
                    data,
                    boundary,
                })));
            }
            let selected = requests.requests.entry(key).map(schedule::Occupied::into_inner);
            if selected
                .as_ref()
                .is_some_and(|entry| entry.lane() == Some(o3::depot::array::Index::<9>::at::<7>()))
            {
                return Ok(ControlFlow::Break(()));
            }
            if events.permit().is_none() {
                return Ok(ControlFlow::Break(()));
            }
            let _ = mode.observer();
            let data = unsafe { ready.take_data(key, data, boundary) };
            let Some(selected) = selected else {
                data.discard();
                return Ok(ControlFlow::Continue(None));
            };
            let control = Requests::<'d, R, 9>::receive(
                selected,
                &mut requests.body_credit,
                self.connection,
                [data],
                boundary,
                self.turn.owner(),
                &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                limits,
                mode,
                self.report,
            );
            requests.requests.account(control);
            return Ok(ControlFlow::Continue(None));
        }
        if events.permit().is_none() {
            return Ok(ControlFlow::Break(()));
        }
        if let Some(observer) = mode.observer()
            && let Some(cause) = ready.rejection()
        {
            observer.diagnostic(cause);
        }
        let event = match drain::Ready::take(ready) {
            Event::Head { message, head } => {
                if A::accepts(head.fields()) {
                    mode.cancel(message.key());
                    return Ok(ControlFlow::Continue(Some(Selected::Head {
                        message,
                        head,
                    })));
                }
                Event::Head { message, head }
            }
            Event::Trailers { message, head } => {
                if let Some(selected) = calls.entry(message.key()) {
                    return Ok(ControlFlow::Continue(Some(Selected::Trailers {
                        selected,
                        head,
                        boundary: message.boundary(),
                    })));
                }
                Event::Trailers { message, head }
            }
            Event::Reset {
                stream,
                reason,
                retired,
            } => {
                if let Some(selected) = calls.entry(stream) {
                    if let Some(write) = retired {
                        super::release_retired(
                            mode,
                            self.turn.owner(),
                            write,
                            cause::Staging::PeerRetired,
                        );
                    }
                    return Ok(ControlFlow::Continue(Some(Selected::Reset { selected })));
                }
                Event::Reset {
                    stream,
                    reason,
                    retired,
                }
            }
            Event::Data { message, data } => {
                if let Some(selected) = calls.entry(message.key()) {
                    return Ok(ControlFlow::Continue(Some(Selected::Data {
                        selected,
                        data,
                        boundary: message.boundary(),
                    })));
                }
                Event::Data { message, data }
            }
            event @ (Event::Control | Event::Established | Event::Retired(_)) => event,
        };
        requests.event::<_, _, A, G, _>(
            router.as_mut(),
            self.connection,
            event,
            tasks,
            index,
            mode,
            limits,
            &mut self.turn,
            self.report,
        )?;
        Ok(ControlFlow::Continue(None))
    }

    fn poll_wake(&mut self) -> Option<schedule::Wake<stream::Key>> {
        let wake = self.connection.poll_wake()?;
        if self.http.3.requests.wake(wake) != 0 {
            self.turn.wake().wake();
        }
        Some(wake)
    }

    fn drain(
        &mut self,
        app: &mut A,
        state: &mut A::State,
        retry: bool,
    ) -> Result<drain::Progress, server::app::Error<A::Failure>> {
        let work = self.turn.work();
        let reserve = A::reserve(work);
        let mut progress = app.drive(state, self)?;
        let (router, tasks, index, requests, mode, limits) = &mut *self.http;
        let (tasks, index, requests, mode, limits) = (
            &mut **tasks,
            &mut **index,
            &mut **requests,
            &mut **mode,
            *limits,
        );
        if !A::ENABLED {
            requests.flow_wakes(self.connection);
        }
        if requests
            .pump::<_, _, _, _, _, _, true>(
                self.connection,
                self.turn.owner(),
                &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                limits,
                work,
                mode,
                self.report,
            )
            .turns
            != 0
        {
            progress.record();
        }
        if self.connection.ingress().is_blocked() && requests.requests.has_runnable() {
            if !A::ENABLED {
                requests.flow_wakes(self.connection);
            }
            if requests
                .pump::<_, _, _, _, _, _, false>(
                    self.connection,
                    self.turn.owner(),
                    &mut (router.as_mut(), &mut *tasks, &mut *index, self.turn.wake()),
                    limits,
                    work,
                    mode,
                    self.report,
                )
                .turns
                != 0
            {
                progress.record();
            }
        }
        drop(reserve);
        if retry && !progress.has_drained() && !progress.is_exhausted() {
            progress.merge(requests.batch::<_, _, A, G, _>(
                router.as_mut(),
                self.connection,
                tasks,
                index,
                mode,
                limits,
                &mut self.turn,
                self.report,
            ));
        }
        if A::ENABLED {
            while let Some(wake) = self.connection.poll_wake() {
                let changed = requests.requests.wake(wake) != 0;
                if A::wake(state, wake) || changed {
                    self.turn.wake().wake();
                }
            }
        }
        Ok(progress)
    }
}
