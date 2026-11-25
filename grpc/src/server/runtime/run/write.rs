use std::mem;

use dope::core::driver::schedule::clock;
use sark_core::manifold;
use sark_h2::{
    conn::event,
    server::app,
};

use crate::{
    Reason,
    server::{
        call::Handler,
        egress::draft,
        runtime::{
            Connection, policy,
            run::{drive, Failure},
            state::{self, Store, active},
        },
        service::{self, handler, messages::Messages, reply::Reply},
    },
};

impl<'run, 'r, 'd, X, O, P> drive::Driver<'run, X, O, P>
where
    O: Copy + Eq + 'd,
    X: policy::Dispatch<'d, O, Target = active::Entry<'r>>,
    X::Timer: drive::Mode<'d>,
    P: app::Diagnostic<Failure, O>,
    X::Storage<state::Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>>:
        state::storage::Storage<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
{
    pub(super) fn finish<E: event::Evidence>(
        &mut self,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        turn: &mut app::Turn<'_, '_, '_, 'd, O>,
        entry: active::Entry<'r>,
    ) -> Result<(), crate::Status> {
        let owner = self.owner;
        let key = entry.key();
        let Some(record) = state.calls.records.get_mut(key) else { return Ok(()); };
        let Some(call) = record.active() else { return Ok(()); };
        let Some(input) = call.input.as_mut() else { return Ok(()); };
        let index = manifold::raw::Key::slot(key);
        state.calls.data.try_bind(index)?.try_release(input)?;
        let next = match input.head.take() {
            None => {
                let trailers = mem::take(&mut input.trailers);
                let draft = match draft::Draft::try_new(&mut state.egress, key) {
                    Ok(draft) => draft,
                    Err(status) => {
                        drop(trailers);
                        call.input = None;
                        return Err(status);
                    }
                };
                let mut reply = Reply::with_writer(draft);
                let mut cx = service::Stream::new(key.id());
                self.exec.trailers(owner, entry, &mut call.handler, &mut cx, trailers, &mut reply);
                let next = match (call.output, reply.is_finished()) {
                    (_, true) => handler::RequestState::Complete,
                    (handler::Production::Ready, false) => handler::RequestState::Produce,
                    (handler::Production::Idle, false) => {
                        reply.finish_with(crate::Status::ok());
                        handler::RequestState::Complete
                    }
                };
                call.input = None;
                state.calls.reply(reply)?;
                next
            }
            Some(head) => {
                let mut messages = match state.calls.messages.try_bind_mut(index) {
                    Ok(messages) => messages,
                    Err(error) => {
                        input.head = Some(head);
                        return Err(error.into());
                    }
                };
                let input = service::Request {
                    stream_id: key.id(),
                    head,
                    messages: Messages::new(messages.borrow_mut()),
                    trailers: mem::take(&mut input.trailers),
                };
                let draft = match draft::Draft::try_new(&mut state.egress, key) {
                    Ok(draft) => draft,
                    Err(status) => {
                        drop(input);
                        messages.clear();
                        drop(messages);
                        call.input = None;
                        return Err(status);
                    }
                };
                let mut output = service::Response::with_writer(draft);
                let next = self.exec.request(turn, entry, &mut call.handler, input, &mut output);
                messages.clear();
                drop(messages);
                call.input = None;
                match next {
                    policy::RequestState::Complete => {
                        state.calls.response(output)?;
                        handler::RequestState::Complete
                    }
                    policy::RequestState::Produce => {
                        state.calls.open(output)?;
                        handler::RequestState::Produce
                    }
                    policy::RequestState::Pending => {
                        drop(output);
                        return Ok(());
                    }
                }
            }
        };
        match next {
            handler::RequestState::Complete => self.complete(state, conn, entry),
            handler::RequestState::Produce => entry.output(),
        }
        Ok(())
    }

    pub(super) fn completion<E: event::Evidence>(
        &mut self,
        permission: X::Completion,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        entry: active::Entry<'r>,
    ) -> Result<(), crate::Status> {
        let key = entry.key();
        let draft = draft::Draft::try_new(&mut state.egress, key)?;
        let Some(call) = state.calls.handler_mut(key) else {
            return Err(crate::Status::new(crate::Code::Internal, Reason::CallState));
        };
        let mut output = service::Response::with_writer(draft);
        let phase = self.exec.publish(permission, self.owner, entry, call, &mut output);
        match phase {
            handler::RequestState::Complete => {
                state.calls.response(output)?;
                self.complete(state, conn, entry);
            }
            handler::RequestState::Produce => {
                state.calls.open(output)?;
                entry.output();
            }
        }
        Ok(())
    }

    pub(super) fn output<E: event::Evidence>(
        &mut self,
        now: clock::Moment<'d>,
        state: &mut Store<'r, 'd, Handler<X::Call, X::State>, X::Timer>,
        conn: &mut Connection<'d, E>,
        entry: active::Entry<'r>,
    ) -> Result<(), crate::Status> {
        let key = entry.key();
        let draft = draft::Draft::try_new(&mut state.egress, key)?;
        let Some(call) = state.calls.handler_mut(key) else {
            return Err(crate::Status::new(crate::Code::Internal, Reason::CallState));
        };
        let mut reply = Reply::with_writer(draft);
        let mut output =
            <X::Timer as drive::Mode<'d>>::output(now, entry, &mut state.output_deadlines);
        let outcome = self.exec.output(self.owner, entry, call, &mut output, &mut reply);
        let phase = outcome.resolve(&mut reply)?;
        state.calls.reply(reply)?;
        drop(output);
        if matches!(
            phase,
            handler::OutputState::Produced | handler::OutputState::Blocked
        ) && let Some(times) =
            <X::Timer as state::Timing<'d>>::timers(&mut state.output_deadlines)
        {
            times.cancel(entry);
        }
        match phase {
            handler::OutputState::Produced => {
                entry.output();
            }
            handler::OutputState::Blocked => {
                entry.block();
            }
            handler::OutputState::Pending => {}
            handler::OutputState::Complete => self.complete(state, conn, entry),
        }
        Ok(())
    }
}
