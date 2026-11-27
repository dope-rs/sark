use std::{fmt, pin};

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use dope::core::driver::schedule::{app, ready::task::owner::{Owner, Scope}};
use o3::buffer::hold;
use sark_core::{
    life::{self, owners},
    manifold::{
        schedule,
        task::response::State,
    },
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{
    frame::numbers,
    server::{
        self, state,
        task::{response, *},
    },
    stream,
};

pub struct Completion<'a, 'd, ID: Identity + 'd, A, M, P, F>
where
    A: Application<'d, ID>,
    F: rules::Policy,
{
    pub(super) tasks: &'a mut registry::Table,
    pub(super) connection: conn::Id<'d, ID>,
    pub(super) task_index: &'a mut registry::Index<A::Task>,
    pub(super) state: &'a mut Book<'d, ID, A>,
    pub(super) carrier: &'a mut crate::conn::machine::Connection<'d, crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    pub(super) limits: server::Config,
    pub(super) mode: &'a mut M,
    pub(super) report: &'a mut P,
}

impl<'d, ID: Identity + 'd, A, M, P, F> Completion<'_, 'd, ID, A, M, P, F>
where
    A: Application<'d, ID>,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    pub fn scope(&self) -> Scope<Target<'d, ID>> {
        Scope::Exact(Owner::from(self.connection))
    }

    pub fn reset(
        &mut self,
        router: pin::Pin<&mut A>,
        failure: (stream::Key, numbers::ErrorCode),
    ) {
        let (stream, error) = failure;
        let call = identify(self.connection, stream);
        let error = match self.state.incoming.entry(stream) {
            Some(occupied) => match ingress::discard(
                occupied,
                &mut self.state.build_ready,
                &mut self.state.admission_ready,
                &mut self.state.body_credit,
                self.mode.body(call),
            ) {
                Ok(()) => error,
                Err(error) => error.code(),
            },
            None => error,
        };
        super::drive::reset_output(
            router, self.tasks, self.task_index, self.connection, self.carrier,
            &mut self.state.responses, self.mode, stream, error,
        );
    }

    pub fn pump<S: service::Select<'d, A, Fields = F>>(
        self,
        router: pin::Pin<&mut A>,
        work: app::Work<'_, 'd>,
    ) {
        self.state.pump::<true, _, _, _, S>(
            self.carrier, router, self.tasks, self.task_index, self.connection,
            self.limits, schedule::Egress::Unchanged, work, self.mode, self.report,
        );
    }

    pub fn pending(&mut self, target: Target<'d, ID>) {
        if !M::ENABLED {
            return;
        }
        if self.task_index.get(target.stream()).is_none() {
            return;
        }
        self.mode.observe(life::Event::TaskPollPending(identify(
            self.connection,
            target.stream(),
        )));
    }

    pub fn entry(&mut self, target: Target<'d, ID>) -> Option<TaskEntry<'_, A::Task>> {
        self.tasks.entry(self.task_index, target.stream())
    }

    pub fn complete(
        &mut self,
        target: Target<'d, ID>,
        id: sark_http::request::Id<'d>,
        output: A::Fixed,
    ) -> Result<(), (stream::Key, numbers::ErrorCode)> {
        let stream = target.stream();
        if !target.unreported() {
            return Err((stream, numbers::ErrorCode::InternalError));
        }
        let call = identify(self.connection, stream);
        self.mode.observe(life::Event::TaskPollReady(call));
        let next = self.state.activation(self.carrier, self.limits);
        self.state.responses.try_insert(
            stream,
            response::Response::Fixed { id, output },
            schedule::Activation::control(next),
        ).map_err(rejected::<ID, A>)?;
        state::Transitions::ready(self.mode, call);
        Ok(())
    }

    pub fn head(&mut self, target: &mut Target<'d, ID>) -> Result<(), (stream::Key, numbers::ErrorCode)> {
        let stream = target.stream();
        if self.task_index.get(stream).is_none() {
            return Ok(());
        }
        if !target.unreported() {
            return Err((stream, numbers::ErrorCode::InternalError));
        }
        let call = identify(self.connection, stream);
        let next = self.state.activation(self.carrier, self.limits);
        self.state.responses.try_insert(
            stream,
            response::Response::Task,
            schedule::Activation::control(next),
        ).map_err(rejected::<ID, A>)?;
        target.reported();
        self.mode.observe(life::Event::TaskPollReady(call));
        state::Transitions::ready(self.mode, call);
        Ok(())
    }

    pub fn chunk<E: fmt::Debug>(
        &mut self,
        target: Target<'d, ID>,
        chunk: Result<sark_http::payload::response::dispatch::chunk::Chunk<'d>, E>,
    ) -> Result<(), (stream::Key, numbers::ErrorCode)> {
        let stream = target.stream();
        if self.task_index.get(stream).is_none() {
            return Ok(());
        }
        let call = identify(self.connection, stream);
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(cause) => {
                crate::server::runtime::app::response(self.mode, call, &cause, self.report);
                return Err((stream, numbers::ErrorCode::InternalError));
            }
        };
        let next = self.state.activation(self.carrier, self.limits);
        let pending = server::response::Pending::single(chunk.into_owner());
        let acquired = if M::ENABLED { pending.retention() } else { hold::Charge::default() };
        self.state.responses.try_insert(
            stream,
            response::Response::Body { pending, state: State::Streaming },
            schedule::Activation::data(next),
        ).map_err(rejected::<ID, A>)?;
        if !acquired.is_empty() {
            owners::Projection::new(self.mode).apply(owner::Effect::new(
                call,
                acquired,
                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
            ));
        }
        Ok(())
    }

    pub fn end(&mut self, target: Target<'d, ID>) -> Result<(), (stream::Key, numbers::ErrorCode)> {
        let stream = target.stream();
        let next = self.state.activation(self.carrier, self.limits);
        self.state.responses.try_insert(
            stream,
            response::Response::End,
            schedule::Activation::control(next),
        ).map_err(rejected::<ID, A>)
    }
}
