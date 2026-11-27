use std::pin;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::{app, ready};
use dope::manifold::network::listener::conn;
use o3::buffer::resident::Shared;
use o3::depot::{self, queue::indexed::keyed};
use sark_core::{
    body,
    life,
    life::Observer as _,
    manifold::{
        schedule,
        server::{Event, drain},
        stream::{Boundary, Message as _, Section},
    },
};
use sark_http::{
    field::metadata::{
        block,
        section::{
            self,
            state::{RetainedHead, Selected},
        },
    },
    owner::cause,
};

use crate::{
    conn::{Error, machine::Connection},
    frame::numbers,
    server::{
        self, payload,
        state,
        task::{
            app::*,
            response, *,
        },
    },
    stream,
};

pub(in crate::server::task) struct Drive<
    'a,
    'd,
    ID: Identity + 'd,
    R,
    Q,
> where
    R: crate::server::task::Application<'d, ID>,
{
    pub(in crate::server::task) router: pin::Pin<&'a mut R>,
    pub(in crate::server::task) tasks: &'a mut registry::Table,
    pub(in crate::server::task) conn: conn::Id<'d, ID>,
    pub(in crate::server::task) parent: ready::Target<'d>,
    pub(in crate::server::task) index: &'a mut registry::Index<R::Task>,
    pub(in crate::server::task) state: &'a mut Book<'d, ID, R>,
    pub(in crate::server::task) limits: server::Config,
    pub(in crate::server::task) mode: &'a mut Q,
}

pub struct Input<'a, 'd, ID, R, F, O: body::credit::Origin>
where
    ID: Identity + 'd,
    R: crate::server::task::Application<'d, ID>,
    F: section::rules::Policy,
{
    pub(in crate::server::task) conn: conn::Id<'d, ID>,
    pub(in crate::server::task) parent: ready::Target<'d>,
    pub(in crate::server::task) limits: server::Config,
    pub(in crate::server::task) tasks: &'a mut registry::Table,
    pub(in crate::server::task) index: &'a mut registry::Index<R::Task>,
    pub(in crate::server::task) native: &'a mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
    pub(in crate::server::task) responses: &'a mut schedule::Runtime<
        stream::Key, Resident<'d, ID, R>, crate::conn::DataBlock,
    >,
    pub(in crate::server::task) build_ready: &'a mut keyed::Fifo<
        stream::Key, ingress::Build,
    >,
    pub(in crate::server::task) admission_ready: &'a mut keyed::Fifo<
        stream::Key, ingress::Admission,
    >,
    pub(in crate::server::task) origin: std::marker::PhantomData<fn(O) -> O>,
}

impl<'d, ID, R, F, O: body::credit::Origin> Input<'_, 'd, ID, R, F, O>
where
    ID: Identity + 'd,
    R: crate::server::task::Application<'d, ID>,
    F: section::rules::Policy,
{
    pub fn conn(&self) -> conn::Id<'d, ID> { self.conn }

    pub fn parent(&self) -> ready::Target<'d> { self.parent }

    pub fn limits(&self) -> server::Config { self.limits }

    pub fn vacant(
        &mut self,
        key: stream::Key,
    ) -> Result<registry::Vacant<'_, R::Task>, numbers::ErrorCode> {
        self.tasks.vacant(self.index, key).map_err(registry::Error::code)
    }

    pub fn reset<M: state::Transitions<conn::Id<'d, ID>>>(
        &mut self,
        router: pin::Pin<&mut R>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) {
        reset_output(
            router, self.tasks, self.index, self.conn,
            self.native, self.responses, mode, key, code,
        );
    }

    pub fn started<M: state::Transitions<conn::Id<'d, ID>>>(&self, key: stream::Key, mode: &mut M) {
        state::Transitions::started(mode, identify(self.conn, key));
    }

    pub fn admitted<M: state::Transitions<conn::Id<'d, ID>>>(&self, key: stream::Key, mode: &mut M) {
        mode.observe(life::Event::TaskAdmitted(identify(self.conn, key)));
    }

    pub fn defer<Q>(
        &mut self,
        input: &mut body::credit::Loan<
            o3::mem::slot::Occupied<'_, IncomingTurn<'_, R::Incoming, Q>>, O,
        >,
    ) {
        let selected = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(
            selected.occupied.table(), selected.occupied.key(),
            unsafe { selected.link.as_ref() }, self.build_ready,
        );
        unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.move_to_back();
    }

    pub fn detach<'a, 'slot, Q>(
        &mut self,
        mut input: body::credit::Loan<
            o3::mem::slot::Occupied<'a, IncomingTurn<'slot, R::Incoming, Q>>, O,
        >,
    ) -> body::credit::Loan<
        o3::mem::slot::Occupied<'a, IncomingSlot<'slot, R::Incoming, Q>>, O,
    > {
        let selected = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(
            selected.occupied.table(), selected.occupied.key(),
            unsafe { selected.link.as_ref() }, self.build_ready,
        );
        unsafe { keyed::Slot::from_source(depot::raw::Proof::new(owner)) }.remove();
        let pointer = std::ptr::NonNull::from(&mut selected.occupied);
        // The same scope issued this sole Turn; its remaining link is non-owning.
        unsafe { input.project(pointer) }
    }

    pub fn headers_ready(&mut self) -> bool {
        self.native.streams().headers().is_ready()
    }

    pub fn error<M, P>(&mut self, key: stream::Key, error: Error, mode: &mut M, report: &mut P) -> numbers::ErrorCode
    where
        M: state::Transitions<conn::Id<'d, ID>>,
        P: crate::server::app::Response<conn::Id<'d, ID>>,
    {
        let code = error.code();
        server::runtime::app::response(mode, identify(self.conn, key), &error, report);
        code
    }

    pub fn discard<M: state::Transitions<conn::Id<'d, ID>>>(
        &mut self,
        input: body::credit::Loan<o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming>>, O>,
        ledger: &mut body::credit::raw::Ledger<'_, O>,
        mode: &mut M,
    ) -> Result<(), payload::Error> {
        let key = input.get().key();
        ingress::discard_bound(input, self.build_ready, self.admission_ready, ledger, mode.body(identify(self.conn, key)))
    }

    /// # Safety
    /// `link` is the selected task field in this same incoming slot.
    pub unsafe fn pending<Q>(
        &mut self,
        input: &mut body::credit::Loan<o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming, Q>>, O>,
        link: std::ptr::NonNull<BuildLink>,
    ) {
        let root = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(root.table(), root.key(), unsafe { link.as_ref() }, self.build_ready);
        match keyed::Slot::try_new(owner) {
            Ok(member) => { member.move_to_back(); }
            Err(vacant) => { vacant.push::<false>(); }
        }
    }

    /// # Safety
    /// `link` is the selected task field in this same incoming slot.
    pub unsafe fn detach_received<Q>(
        &mut self,
        input: &mut body::credit::Loan<o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming, Q>>, O>,
        link: std::ptr::NonNull<BuildLink>,
    ) {
        let root = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(root.table(), root.key(), unsafe { link.as_ref() }, self.build_ready);
        if let Ok(member) = keyed::Slot::try_new(owner) { member.remove(); }
    }

    pub fn response_parts(
        &mut self,
        key: stream::Key,
    ) -> Option<(
        response::Vacancy<'_, 'd, R::Duplex, R::Fixed>,
        &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
    )> {
        let vacant = self.responses.vacant(key)?.into_inner();
        Some((vacant, self.native))
    }

    pub fn queue_input<M: state::Transitions<conn::Id<'d, ID>>>(&mut self, key: stream::Key, mode: &mut M) -> Result<(), numbers::ErrorCode> {
        self.queue(key, response::Response::Input, mode)
    }

    pub fn queue_status<M: state::Transitions<conn::Id<'d, ID>>>(
        &mut self,
        key: stream::Key,
        status: sark_http::payload::response::status::Code,
        mode: &mut M,
    ) -> Result<(), numbers::ErrorCode> {
        self.queue(key, response::Response::Status(status), mode)
    }

    fn queue<M: state::Transitions<conn::Id<'d, ID>>>(&mut self, key: stream::Key, value: Resident<'d, ID, R>, mode: &mut M) -> Result<(), numbers::ErrorCode> {
        let blocked = self.native.output().len() >= self.limits.max_outbound_bytes;
        self.responses.try_insert(
            key, value,
            schedule::Activation::control(blocked.then_some(crate::conn::DataBlock::Egress)),
        ).map_err(|error| rejected::<ID, R>(error).1)?;
        state::Transitions::ready(mode, identify(self.conn, key));
        Ok(())
    }

    /// # Safety
    /// The exact selected route has just initialized this detached A field.
    pub unsafe fn queue_admission<Q>(
        &mut self,
        input: &mut body::credit::Loan<
            o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming, Q>>, O,
        >,
        link: std::ptr::NonNull<AdmissionLink>,
    ) {
        let root = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(
            root.table(), root.key(), unsafe { link.as_ref() }, self.admission_ready,
        );
        unsafe { keyed::Slot::<_, _, false>::from_source(depot::raw::Proof::new(owner)) }
            .push::<false>();
    }

    /// # Safety
    /// The exact selected route has just initialized this detached B field.
    pub unsafe fn queue_build<Q>(
        &mut self,
        input: &mut body::credit::Loan<
            o3::mem::slot::Occupied<'_, IncomingSlot<'_, R::Incoming, Q>>, O,
        >,
        link: std::ptr::NonNull<BuildLink>,
    ) {
        let root = unsafe { input.as_mut_ptr().as_mut() };
        let owner = ingress::Queue::new(
            root.table(), root.key(), unsafe { link.as_ref() }, self.build_ready,
        );
        unsafe { keyed::Slot::<_, _, false>::from_source(depot::raw::Proof::new(owner)) }
            .push::<false>();
    }
}

impl<'a, 'd, ID: Identity + 'd, R, Q> Drive<'a, 'd, ID, R, Q>
where
    R: crate::server::task::Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
{
    pub(super) fn head<A: service::Select<'d, R, Fields = F>, F: section::rules::Policy>(
        mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        head: RetainedHead<F::Block, Selected<F>, Option<block::Plan>>,
        boundary: Boundary,
        section: Section,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> Result<(), Error>
    where R: Application<'d, ID> {
        let call = identify(self.conn, stream);
        if matches!(section, Section::Trailing) {
            if matches!(boundary, Boundary::End) {
                inputs::finish(self, connection, stream, report)?;
            }
            return Ok(());
        }
        self.mode.observe(life::Event::ExchangeOpened(call));
        let Ok(head) = head.try_request() else {
            self.reset(connection, stream, numbers::ErrorCode::ProtocolError);
            return Ok(());
        };
        let head = match A::try_head(self.router.as_ref().get_ref(), head) {
            Ok(head) => head,
            Err(error) => {
                if matches!(boundary, Boundary::End) {
                    self.mode.observe(life::Event::InputFinished(call));
                }
                self.queue(connection, stream, response::Response::Status(error.status()));
                return Ok(());
            }
        };
        let book = &mut *self.state;
        let mut selected = std::mem::ManuallyDrop::new(book.incoming.try_vacant(stream));
        book.body_credit.scope(|mut ledger| {
            // Vacancy success and rejection both belong to this one selected Book.
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut native = Input {
                conn: self.conn,
                parent: self.parent,
                limits: self.limits,
                tasks: self.tasks,
                index: self.index,
                native: connection,
                responses: &mut book.responses,
                build_ready: &mut book.build_ready,
                admission_ready: &mut book.admission_ready,
                origin: std::marker::PhantomData,
            };
            R::begin_incoming(
                self.router.as_mut(), head, input, &mut ledger, &mut native, self.mode,
                stream, boundary, report,
            )
        })
    }

    pub(super) fn can_resume<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
    ) -> bool
    {
        !connection.output().is_empty()
            || <R::Work as Schedule<'d, ID, R>>::is_ready(self.state, connection)
    }

    pub(super) fn reborrow(&mut self) -> Drive<'_, 'd, ID, R, Q> {
        Drive {
            router: self.router.as_mut(),
            tasks: &mut *self.tasks,
            conn: self.conn,
            parent: self.parent,
            index: &mut *self.index,
            state: &mut *self.state,
            limits: self.limits,
            mode: &mut *self.mode,
        }
    }

    /// Drains one connection's ready tasks inside the current application turn,
    /// avoiding a second manifold round-trip for newly CPU-ready work.
    pub(super) fn batch<A: service::Select<'d, R, Fields = F>, F: section::rules::Policy>(
        self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> drain::Progress
    where R: Application<'d, ID> {
        let native = handoffs::Completion {
            tasks: self.tasks,
            connection: self.conn,
            state: self.state,
            carrier: connection,
            task_index: self.index,
            mode: self.mode,
            report,
            limits: self.limits,
        };
        R::drive_tasks::<Q, _, F, A>(self.router, native, work, driver)
    }

    pub(in crate::server::task) fn queue<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        value: Resident<'d, ID, R>,
    ) {
        let next = self.state.activation(connection, self.limits);
        match self
            .state
            .responses
            .try_insert(stream, value, schedule::Activation::control(next))
        {
            Ok(()) => state::Transitions::ready(self.mode, identify(self.conn, stream)),
            Err(failure) => self.reject(connection, failure),
        }
    }

    pub(in crate::server::task) fn reject<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        failure: schedule::Insert<stream::Key, Resident<'d, ID, R>>,
    ) {
        let (stream, error) = rejected::<ID, R>(failure);
        self.reset(connection, stream, error)
    }

    pub(in crate::server::task) fn reset<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        error: numbers::ErrorCode,
    ) {
        let exchange = identify(self.conn, stream);
        let book = &mut *self.state;
        let error = match book.incoming.entry(stream) {
            Some(occupied) => match ingress::discard(
                occupied, &mut book.build_ready, &mut book.admission_ready,
                &mut book.body_credit, self.mode.body(exchange),
            ) {
                Ok(()) => error,
                Err(error) => error.code(),
            },
            None => error,
        };
        reset_output(
            self.router.as_mut(), self.tasks, self.index, self.conn,
            connection, &mut book.responses,
            self.mode, stream, error,
        );
    }

    pub(super) fn build<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
    ) where R: Application<'d, ID> {
        let book = &mut *self.state;
        let Some((selected, admission_ready, build_ready, credit)) = (ingress::Data {
            entries: &mut book.incoming,
            ready: &mut book.build_ready,
            admission: &mut book.admission_ready,
            credit: &mut book.body_credit,
        }).take_build() else {
            return;
        };
        credit.scope(|mut ledger| {
            let mut selected = std::mem::ManuallyDrop::new(selected);
            // The selected incoming slot and this ledger came from one Book.
            let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
            let mut native = Input {
                conn: self.conn,
                parent: self.parent,
                limits: self.limits,
                tasks: self.tasks,
                index: self.index,
                native: connection,
                responses: &mut book.responses,
                build_ready,
                admission_ready,
                origin: std::marker::PhantomData,
            };
            R::poll_incoming(
                self.router.as_mut(), input, &mut ledger, &mut native, self.mode,
                body::DEFAULT_BUILD_STEP_BUDGET,
            );
        });
    }

    pub(super) fn event<A: service::Select<'d, R, Fields = F>, F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
        event: Event<'d, Connection<'d, crate::ServerRole, F, Shared<'d>>>,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> Result<(), Error>
    {
        match event {
            Event::Head {
                message,
                head,
                section,
            } => self.reborrow().head::<A, _>(
                connection,
                message.key(),
                head,
                message.boundary(),
                section,
                report,
            )?,
            Event::Data { message, data } => {
                inputs::apply(
                    self.reborrow(), connection, message.key(), data, message.boundary(), report,
                )?
            }
            Event::Retired(write) => {
                release_retired(self.mode, self.conn, write, cause::Staging::PeerRetired)
            }
            Event::Reset {
                stream, retired, ..
            } => {
                self.mode.cancel(stream);
                if let Some(write) = retired {
                    release_retired(self.mode, self.conn, write, cause::Staging::PeerRetired);
                }
                let exchange = identify(self.conn, stream);
                let book = &mut *self.state;
                let mut retire = match book.incoming.entry(stream) {
                    None => false,
                    Some(occupied) => {
                        if let Err(error) = ingress::discard(
                            occupied, &mut book.build_ready, &mut book.admission_ready,
                            &mut book.body_credit, self.mode.body(exchange),
                        ) {
                            connection.streams().cancel(stream, error.code());
                        }
                        true
                    }
                };
                let stream = exchange.stream();
                if let Some(response) = self.state.responses.entry(stream) {
                    retire = true;
                    response::discard(
                        response.into_inner().into_owner(),
                        connection,
                        exchange,
                        self.mode,
                        cause::Staging::Reset,
                    );
                }
                if let Some(task) = self.tasks.take_stream(self.index, stream) {
                    retire = true;
                    let unreported = R::cancel(self.router.as_mut(), task);
                    if unreported {
                        self.mode.observe(life::Event::TaskCancelled(exchange));
                    }
                }
                if retire {
                    exchange.retire(self.mode, life::Outcome::Cancelled);
                }
            }
            Event::Established => {
                self.mode
                    .observe(life::Event::SessionEstablished(self.conn));
            }
            Event::Control => {}
        }
        Ok(())
    }


}

impl<'d, ID, R, Q, A>
    crate::server::app::Exchange<
        'd, A, crate::conn::event::Retirement, conn::Id<'d, ID>,
    > for Drive<'_, 'd, ID, R, Q>
where
    ID: Identity + 'd,
    R: crate::server::task::Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    A: service::Select<'d, R>
        + crate::server::app::Application<
            'd, crate::conn::event::Retirement, conn::Id<'d, ID>,
        >,
{
    const HTTP: bool = true;

    fn next<'s, T, P: crate::server::app::Response<conn::Id<'d, ID>>>(
        &mut self,
        connection: &mut service::Connection<'d, A>,
        drain: &mut drain::Events<'_, 'd>,
        calls: Option<&'s mut schedule::Runtime<stream::Key, T, crate::conn::DataBlock>>,
        report: &mut P,
    ) -> Result<Option<(
        Event<'d, service::Connection<'d, A>>,
        Option<schedule::Occupied<'s, stream::Key, T, crate::conn::DataBlock>>,
    )>, Error> {
        use sark_core::manifold::server::Connection as _;
        let Some(ready) = connection.ready() else { return Ok(None); };
        if let Some(key) = ready.data_stream() {
            if let Some(calls) = calls {
                if let Some(call) = calls.entry(key) {
                    if drain.permit().is_none() { return Ok(None); }
                    if let Some(observer) = self.mode.observer()
                        && let Some(cause) = ready.rejection()
                    {
                        observer.diagnostic(cause);
                    }
                    return Ok(Some((drain::Ready::take(ready), Some(call))));
                }
            }
            let book = &mut *self.state;
            let mut selected = book.incoming.entry(key);
            if let Some(selected) = selected.as_mut()
                && let Some(link) = selected.get_mut().build_mut()
                && link.is_linked(key)
            {
                return Ok(None);
            }
            if drain.permit().is_none() { return Ok(None); }
            if let Some(observer) = self.mode.observer()
                && let Some(cause) = ready.rejection()
            {
                observer.diagnostic(cause);
            }
            match drain::Ready::take(ready) {
                Event::Data { message, data } => {
                    book.body_credit.scope(|mut ledger| {
                        let mut selected = selected.map(std::mem::ManuallyDrop::new);
                        let input = selected.as_mut().map(|selected| {
                            // The ready event and this exact Book slot retain one root.
                            unsafe { ledger.bind_mut(&mut **selected).into_slot() }
                        });
                        let mut native = Input {
                            conn: self.conn,
                            parent: self.parent,
                            limits: self.limits,
                            tasks: self.tasks,
                            index: self.index,
                            native: connection,
                            responses: &mut book.responses,
                            build_ready: &mut book.build_ready,
                            admission_ready: &mut book.admission_ready,
                            origin: std::marker::PhantomData,
                        };
                        inputs::push(
                            self.router.as_mut(), input, &mut ledger, &mut native, self.mode,
                            key, data, message.boundary(), report,
                        )
                    })?;
                }
                event => {
                    drop(selected);
                    self.event::<A, _>(connection, event, report)?;
                }
            }
            return Ok(Some((Event::Control, None)));
        }
        if drain.permit().is_none() { return Ok(None); }
        if let Some(observer) = self.mode.observer()
            && let Some(cause) = ready.rejection()
        {
            observer.diagnostic(cause);
        }
        let event = drain::Ready::take(ready);
        let key = match &event {
            Event::Head { section: Section::Initial, .. } => return Ok(Some((event, None))),
            Event::Head { message, .. } => Some(message.key()),
            Event::Reset { stream, .. } => Some(*stream),
            _ => None,
        };
        if let (Some(key), Some(calls)) = (key, calls)
            && let Some(call) = calls.entry(key)
        {
            return Ok(Some((event, Some(call))));
        }
        self.event::<A, _>(connection, event, report)?;
        Ok(Some((Event::Control, None)))
    }

    fn event<P: crate::server::app::Response<conn::Id<'d, ID>>>(
        &mut self,
        connection: &mut service::Connection<'d, A>,
        event: Event<'d, service::Connection<'d, A>>,
        report: &mut P,
    ) -> Result<(), Error> {
        Drive::event::<A, _>(self, connection, event, report)
    }

    fn claim(&mut self, key: stream::Key) { self.mode.cancel(key); }

    fn retired(&mut self, write: crate::conn::event::Retirement) {
        release_retired(self.mode, self.conn, write, cause::Staging::PeerRetired);
    }

    fn wake(&mut self, wake: schedule::Wake<stream::Key>) {
        if self.state.responses.wake(wake) != 0 {
            self.parent.wake();
        }
    }

}


impl<'a, 'work, 'd, ID, R, Q, A, P>
    crate::server::runtime::input::Drain<A::Failure>
    for crate::server::runtime::input::Read<
        'a, 'work, 'd, A, crate::conn::event::Retirement,
        conn::Id<'d, ID>, Drive<'_, 'd, ID, R, Q>, P,
    >
where
    ID: Identity + 'd,
    R: crate::server::task::Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    A: service::Select<'d, R>
        + crate::server::app::Application<
            'd, crate::conn::event::Retirement, conn::Id<'d, ID>,
        >,
    P: crate::server::app::Diagnostic<A::Failure, conn::Id<'d, ID>>,
{
    fn drain(&mut self, retry: bool) -> Result<drain::Progress, crate::server::app::Error<A::Failure>> {
        let work = self.turn.work();
        let reserve = A::reserve(work);
        let mut progress = self.app.drive(
            self.state, self.connection, &mut self.turn,
            std::mem::replace(&mut self.egress, schedule::Egress::Unchanged),
            self.http, self.report,
        )?;
        let http = &mut *self.http;
        if http.state.pump::<true, _, _, _, A>(
            self.connection, http.router.as_mut(), http.tasks, http.index, http.conn,
            http.limits, schedule::Egress::Unchanged, work, http.mode, self.report,
        ).turns != 0 {
            progress.record();
        }
        if self.connection.ingress().is_blocked() && http.state.responses.has_runnable()
            && http.state.pump::<false, _, _, _, A>(
                self.connection, http.router.as_mut(), http.tasks, http.index, http.conn,
                http.limits, schedule::Egress::Unchanged, work, http.mode, self.report,
            ).turns != 0
        {
            progress.record();
        }
        drop(reserve);
        if retry && !progress.has_drained() && !progress.is_exhausted() {
            progress.merge(http.reborrow().batch::<A, _>(
                self.connection, work, self.turn.driver(), self.report,
            ));
        }
        book::wakes::<ID, R, A>(
            http.state, self.connection, http.parent, self.state,
        );
        Ok(progress)
    }
}

// The incoming owner has already been consumed or remains separately loaned.
pub(in crate::server::task) fn reset_output<'d, ID, R, Q, F>(
    mut router: pin::Pin<&mut R>,
    tasks: &mut registry::Table,
    index: &mut registry::Index<R::Task>,
    connection_id: conn::Id<'d, ID>,
    connection: &mut Connection<'d, crate::ServerRole, F, Shared<'d>>,
    responses: &mut schedule::Runtime<stream::Key, Resident<'d, ID, R>, crate::conn::DataBlock>,
    mode: &mut Q,
    stream: stream::Key,
    error: numbers::ErrorCode,
)
where
    ID: Identity + 'd,
    R: crate::server::task::Application<'d, ID>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    F: section::rules::Policy,
{
    let exchange = identify(connection_id, stream);
    let response = responses.entry(stream).map(|entry| entry.into_inner().into_owner());
    let retired = connection.streams().retire(stream, error);
    if let Some(write) = retired {
        release_retired(mode, connection_id, write, cause::Staging::Reset);
    }
    if let Some(response) = response {
        response::discard(
            response, connection, exchange, mode, cause::Staging::Reset,
        );
    }
    if let Some(task) = tasks.take_stream(index, stream) {
        let unreported = R::cancel(router.as_mut(), task);
        if unreported {
            mode.observe(life::Event::TaskCancelled(exchange));
        }
    }
    exchange.retire(mode, life::Outcome::Rejected);
}
