use std::pin;

use app::step;
use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::{app, ready};
use dope::core::driver::schedule::ready::task;
use dope::manifold::network::listener::conn;
use o3::buffer::resident::Shared;
use sark_core::{
    body,
    decode::request,
    life,
    life::Observer as _,
    manifold::{
        schedule,
        server::{Event, drain},
        stream::{Boundary, Message as _, Section},
        task::app::{Runtime, Turn},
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
            app::{header::admit, *},
            ingress::Progress,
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
    R: Runtime<'d, Target = Target<'d, ID>>,
{
    pub(in crate::server::task) router: pin::Pin<&'a mut R>,
    pub(in crate::server::task) tasks: &'a mut registry::Table<'d, ID, R::Task>,
    pub(in crate::server::task) conn: conn::Id<'d, ID>,
    pub(in crate::server::task) parent: ready::Target<'d>,
    pub(in crate::server::task) index: &'a mut registry::Index,
    pub(in crate::server::task) state: &'a mut Book<'d, R>,
    pub(in crate::server::task) limits: server::Config,
    pub(in crate::server::task) mode: &'a mut Q,
}

impl<'a, 'd, ID: Identity + 'd, R, Q> Drive<'a, 'd, ID, R, Q>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
{
    pub(super) fn head<A: service::Select<'d, R, Fields = F>, F: section::rules::Policy>(
        mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        head: RetainedHead<F::Block, Selected<F>, Option<block::Plan>>,
        boundary: Boundary,
        section: Section,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> Result<(), Error>
    where
        <R::Head as request::Head<'d>>::Start: admit::Begin<'d, R>,
    {
        let call = identify(self.conn, stream);
        if matches!(section, Section::Trailing) {
            if matches!(boundary, Boundary::End) {
                match self.state.finish_input::<R, _>(call, self.mode) {
                    Ok(Progress::Request(input)) => {
                        // SAFETY: finish removed the buffered request from
                        // this Drive's exact incoming Book for immediate use.
                        unsafe { response::raw::buffered(self, connection, stream, input) }
                    }
                    Ok(Progress::Streaming) => {
                        self.build_for(connection, stream);
                    }
                    Ok(Progress::Idle) => {}
                    Err(error) => self.reset(connection, stream, error.code()),
                }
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
        let start =
            match request::Head::try_start(head, self.limits.max_request_body_bytes, boundary) {
                Ok(start) => start,
                Err(error) => {
                    let error = error.discard();
                    if matches!(boundary, Boundary::End) {
                        self.mode.observe(life::Event::InputFinished(call));
                    }
                    self.reset(connection, stream, payload::Error::Body(error).code());
                    return Ok(());
                }
            };
        self.mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            self.mode.observe(life::Event::InputFinished(call));
        }
        admit::Begin::begin(start, self, connection, stream, report)
    }

    pub(super) fn can_resume<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
    ) -> bool
    where
        <R::Head as request::Head<'d>>::Start: turn::schedule::Schedule<'d, R>,
    {
        !connection.output().is_empty()
            || <R::Head as request::Head<'d>>::Start::is_ready(self.state, connection)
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
        mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> drain::Progress
    where
    {
        use task::owner;
        let scope = owner::Scope::Exact(owner::Owner::from(self.conn));
        let mut done = false;
        let mut progress = drain::Progress::default();
        loop {
            let handoff: handoffs::Completion<'_, 'd, ID, R, Q, _, F> = handoffs::Completion {
                tasks: &mut *self.tasks,
                connection: self.conn,
                task_index: &mut *self.index,
                state: &mut *self.state,
                carrier: &mut *connection,
                limits: self.limits,
                mode: &mut *self.mode,
                report: &mut *report,
            };
            let turn = Runtime::drive(self.router.as_mut(), scope, work, driver, handoff);
            done |= matches!(&turn, Turn::Ready(..));
            let flow = match turn {
                Turn::Ready(Ok(()), receipt) | Turn::Pending(receipt) => {
                    let flow = match Runtime::has_work(self.router.as_ref(), scope) {
                        true => step::Flow::Batch,
                        false => step::Flow::Yield,
                    };
                    receipt.settle(flow)
                }
                Turn::Ready(Err(failure), receipt) => {
                    self.reset(connection, failure.0, failure.1);
                    receipt.settle(step::Flow::Yield)
                }
                Turn::PendingReady(receipt) => receipt.settle(step::Flow::Batch),
                Turn::Idle => break,
                Turn::Deferred => {
                    progress.exhaust();
                    break;
                }
            };
            progress.record();
            match flow {
                step::Flow::Batch => {}
                step::Flow::Yield => break,
            }
        }
        if done {
            self.state.pump::<true, _, _, _, A>(
                connection,
                self.router,
                self.tasks,
                self.index,
                self.conn,
                self.limits,
                schedule::Egress::Unchanged,
                work,
                self.mode,
                report,
            );
        }
        progress
    }

    pub(in crate::server::task) fn queue<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        value: Resident<'d, R>,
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
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        failure: schedule::Insert<stream::Key, Resident<'d, R>>,
    ) {
        let (stream, error) = rejected::<R>(failure);
        self.reset(connection, stream, error)
    }

    pub(in crate::server::task) fn reset<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
        error: numbers::ErrorCode,
    ) {
        let exchange = identify(self.conn, stream);
        let book = &mut *self.state;
        let error = match book.incoming.entry(stream) {
            Some(occupied) => match ingress::discard::<_, _, _, R, _>(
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
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
    ) {
        let book = &mut *self.state;
        let Some((selected, credit)) = ingress::Data {
            entries: &mut book.incoming,
            ready: &mut book.build_ready,
            admission: &mut book.admission_ready,
            credit: &mut book.body_credit,
        }.build().first() else {
            return;
        };
        let result = selected.drive(
            credit, body::DEFAULT_BUILD_STEP_BUDGET, self.router.as_mut(),
            self.tasks, self.index, self.conn, self.parent, self.mode,
            connection, &mut book.responses,
        );
        if let Some((stream, error)) = result {
            self.reset(connection, stream, error);
        }
    }

    pub(in crate::server::task) fn build_for<F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        stream: stream::Key,
    ) {
        let book = &mut *self.state;
        let Some((selected, credit)) = ingress::Data {
            entries: &mut book.incoming,
            ready: &mut book.build_ready,
            admission: &mut book.admission_ready,
            credit: &mut book.body_credit,
        }.build().select(stream) else {
            return;
        };
        let result = selected.drive(
            credit, body::DEFAULT_BUILD_STEP_BUDGET, self.router.as_mut(),
            self.tasks, self.index, self.conn, self.parent, self.mode,
            connection, &mut book.responses,
        );
        if let Some((stream, error)) = result {
            self.reset(connection, stream, error);
        }
    }

    pub(super) fn event<A: service::Select<'d, R, Fields = F>, F: section::rules::Policy>(
        &mut self,
        connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
        event: Event<Connection<crate::ServerRole, F, Shared<'d>>>,
        report: &mut impl crate::server::app::Response<conn::Id<'d, ID>>,
    ) -> Result<(), Error>
    where
        <R::Head as request::Head<'d>>::Start: admit::Begin<'d, R>,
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
                inputs::apply(self.reborrow(), connection, message.key(), data, message.boundary())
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
                        if let Err(error) = ingress::discard::<_, _, _, R, _>(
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
                if let Some((_, task, unreported)) = self.tasks.take_stream(self.index, stream) {
                    retire = true;
                    Runtime::cancel(self.router.as_mut(), task);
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
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    A: service::Select<'d, R>
        + crate::server::app::Application<
            'd, crate::conn::event::Retirement, conn::Id<'d, ID>,
        >,
    <R::Head as request::Head<'d>>::Start: admit::Begin<'d, R>,
{
    fn next<P: crate::server::app::Response<conn::Id<'d, ID>>>(
        &mut self,
        connection: &mut service::Connection<'d, A>,
        drain: &mut drain::Events<'_, 'd>,
        selected: Option<&A::Selection>,
        report: &mut P,
    ) -> Result<Option<Event<service::Connection<'d, A>>>, Error> {
        let Some(ready) = self.state.ready(connection) else {
            return Ok(None);
        };
        if drain.permit().is_none() {
            return Ok(None);
        }
        if let Some(observer) = self.mode.observer()
            && let Some(cause) = ready.rejection()
        {
            observer.diagnostic(cause);
        }
        let event = drain::Ready::take(ready);
        if A::selected(selected, &event) {
            if let Event::Head { message, section: Section::Initial, .. } = &event {
                self.mode.cancel(message.key());
            }
            return Ok(Some(match event {
                Event::Reset { stream, reason, retired } => {
                    if let Some(write) = retired {
                        release_retired(
                            self.mode, self.conn, write, cause::Staging::PeerRetired,
                        );
                    }
                    Event::Reset { stream, reason, retired: None }
                }
                event => event,
            }));
        }
        self.event::<A, _>(connection, event, report)?;
        Ok(Some(Event::Control))
    }

    fn wake(&mut self, wake: schedule::Wake<stream::Key>) {
        if self.state.responses.wake(wake) != 0 {
            self.parent.wake();
        }
    }

}


impl<'a, 'work, 'borrow, 'd, ID, R, Q, A, P>
    crate::server::runtime::input::Drain<A::Failure>
    for crate::server::runtime::input::Read<
        'a, 'work, 'borrow, 'd, A, crate::conn::event::Retirement,
        conn::Id<'d, ID>, Drive<'_, 'd, ID, R, Q>, P,
    >
where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    Q: state::Transitions<conn::Id<'d, ID>>,
    A: service::Select<'d, R>
        + crate::server::app::Application<
            'd, crate::conn::event::Retirement, conn::Id<'d, ID>,
        >,
    <R::Head as request::Head<'d>>::Start: admit::Begin<'d, R>,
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
    tasks: &mut registry::Table<'d, ID, R::Task>,
    index: &mut registry::Index,
    connection_id: conn::Id<'d, ID>,
    connection: &mut Connection<crate::ServerRole, F, Shared<'d>>,
    responses: &mut schedule::Runtime<stream::Key, Resident<'d, R>, crate::conn::DataBlock>,
    mode: &mut Q,
    stream: stream::Key,
    error: numbers::ErrorCode,
)
where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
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
    if let Some((_, task, unreported)) = tasks.take_stream(index, stream) {
        Runtime::cancel(router.as_mut(), task);
        if unreported {
            mode.observe(life::Event::TaskCancelled(exchange));
        }
    }
    exchange.retire(mode, life::Outcome::Rejected);
}
