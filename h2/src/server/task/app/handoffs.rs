use std::fmt;

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::buffer::hold;
use sark_core::{
    life::{self, owners},
    manifold::{
        schedule,
        task::{
            app::{Handoff, Runtime},
            response::State,
        },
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

pub(super) struct Completion<'a, 'd, ID: Identity + 'd, A, M, P, F>
where
    A: Runtime<'d, Target = Target<'d, ID>>,
    F: rules::Policy,
{
    pub(super) tasks: &'a mut registry::Table<'d, ID, A::Task>,
    pub(super) connection: conn::Id<'d, ID>,
    pub(super) task_index: &'a mut registry::Index,
    pub(super) state: &'a mut Book<'d, A>,
    pub(super) carrier: &'a mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    pub(super) limits: server::Config,
    pub(super) mode: &'a mut M,
    pub(super) report: &'a mut P,
}

impl<'d, ID: Identity + 'd, A, M, P, F> Handoff<'d, Target<'d, ID>, A::Fixed>
    for Completion<'_, 'd, ID, A, M, P, F>
where
    A: Runtime<'d, Target = Target<'d, ID>>,
    M: state::Transitions<conn::Id<'d, ID>>,
    P: crate::server::app::Response<conn::Id<'d, ID>>,
    F: rules::Policy,
{
    type Ready = Result<(), (stream::Key, numbers::ErrorCode)>;

    fn pending(self, target: Target<'d, ID>) {
        if !M::ENABLED {
            return;
        }
        let Some(entry) = self.tasks.owner(target, self.connection) else {
            return;
        };
        self.mode.observe(life::Event::TaskPollPending(identify(
            self.connection,
            entry.as_ref().stream,
        )));
    }

    fn complete(
        self,
        target: Target<'d, ID>,
        id: sark_http::request::Id<'d>,
        output: A::Fixed,
    ) -> Self::Ready {
        let Some((stream, task, unreported)) = self
            .tasks
            .owner(target, self.connection)
            .and_then(|entry| registry::Table::take_target(self.task_index, entry))
        else {
            return Ok(());
        };
        if !unreported {
            return Err((stream, numbers::ErrorCode::InternalError));
        }
        drop(task);
        let call = identify(self.connection, stream);
        self.mode.observe(life::Event::TaskPollReady(call));
        let next = self.state.activation(self.carrier, self.limits);
        self.state.responses.try_insert(
            stream,
            response::Response::Fixed { id, output },
            schedule::Activation::control(next),
        ).map_err(rejected::<A>)?;
        state::Transitions::ready(self.mode, call);
        Ok(())
    }

    fn head(self, target: Target<'d, ID>) -> Self::Ready {
        let Some(mut entry) = self.tasks.owner(target, self.connection) else {
            return Ok(());
        };
        let record = entry.as_mut();
        let stream = record.stream;
        if !record.unreported {
            return Err((stream, numbers::ErrorCode::InternalError));
        }
        let call = identify(self.connection, stream);
        let next = self.state.activation(self.carrier, self.limits);
        self.state.responses.try_insert(
            stream,
            response::Response::Task,
            schedule::Activation::control(next),
        ).map_err(rejected::<A>)?;
        record.unreported = false;
        self.mode.observe(life::Event::TaskPollReady(call));
        state::Transitions::ready(self.mode, call);
        Ok(())
    }

    fn chunk<E: fmt::Debug>(
        self,
        target: Target<'d, ID>,
        chunk: Result<sark_http::payload::response::dispatch::chunk::Chunk<'d>, E>,
    ) -> Self::Ready {
        let Some(entry) = self.tasks.owner(target, self.connection) else {
            return Ok(());
        };
        let stream = entry.as_ref().stream;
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
        ).map_err(rejected::<A>)?;
        if !acquired.is_empty() {
            owners::Projection::new(self.mode).apply(owner::Effect::new(
                call,
                acquired,
                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
            ));
        }
        Ok(())
    }

    fn end(self, target: Target<'d, ID>) -> Self::Ready {
        let Some(entry) = self.tasks.owner(target, self.connection) else {
            return Ok(());
        };
        let stream = entry.as_ref().stream;
        let next = self.state.activation(self.carrier, self.limits);
        let Some(taken) = registry::Table::take_target(self.task_index, entry) else {
            return Ok(());
        };
        drop(taken);
        self.state.responses.try_insert(
            stream,
            response::Response::End,
            schedule::Activation::control(next),
        ).map_err(rejected::<A>)
    }
}
