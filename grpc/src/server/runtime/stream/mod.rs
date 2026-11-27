//! Streaming tasks over one exact driver-domain scheduler.
use crate::{
    message,
    protocol::request,
    server::{
        runtime::{
            executor, run,
            state::{self, active},
        },
        service::{
            self,
            handler::{OutputState, Production},
            task::stream::{self, Handler, Route as _},
            timers,
        },
    },
};
use dope::{core::driver::route::KeyTag, manifold::network::listener::conn::Id};
use dope_fiber::{context::wake::RootWaker, task::storage::set};
use sark_h2::server::app;
use std::convert::Infallible;

mod domain;
pub use domain::Domain;

type Fiber<'r, 'life, 'd, H> = stream::Fiber<
    'r,
    'd,
    <H as Handler>::Task<'life, 'd>,
    <H as Handler>::Request<'d>,
    <H as Handler>::Response,
    <H as Handler>::Codec,
>;
type Call<'s, 'd> = Option<set::Id<'s, 'd, Domain>>;

pub struct Work<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> {
    tasks: executor::Tasks<'brand, 's, 'd, Domain, Fiber<'r, 'life, 'd, H>>,
    user: &'life H,
}

impl<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> Work<'brand, 's, 'r, 'life, 'd, H> {
    pub(in crate::server) const fn new(
        user: &'life H,
        tasks: executor::Tasks<'brand, 's, 'd, Domain, Fiber<'r, 'life, 'd, H>>,
    ) -> Self {
        Self { tasks, user }
    }
}

impl<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> run::Business<'r, 'd, Id<'d, KeyTag<0>>>
    for Work<'brand, 's, 'r, 'life, 'd, H>
{
    type Call = Call<'brand, 'd>;
    type Timer = timers::Off;
    type Storage = state::Store<'r, 'd, Self::Call, Self::Timer>;
    type Request = Production;
    type Completion = Infallible;
    const BUFFERED: bool = false;
    const TASKS: bool = true;
    const COMPLETION: Option<Infallible> = None;

    fn start(
        &mut self,
        turn: &mut app::Turn<'_, '_, 'd, Id<'d, KeyTag<0>>>,
        head: request::Head,
        mut start: run::Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        let entry = start.entry();
        let owner = turn.owner();
        let parent = turn.wake();
        let work = turn.work();
        let driver = turn.driver();
        let input = stream::Request {
            stream_id: entry.key().id(),
            head,
        };
        let (codec, route) = match self.user.codec(&input) {
            Ok(start) => start,
            Err(status) => {
                start.response().finish_with(status);
                start.finish(None, None, Production::Idle);
                return;
            }
        };
        let shape = route.shape();
        let timer = driver.driver_ref().timer();
        let call = self.user.stream(input, route);
        *start.response().metadata_mut() = call.metadata;
        let fiber = stream::Fiber::new(call.task, codec, shape, timer, entry);
        let task = match self.tasks.try_insert(fiber, RootWaker::from(parent), owner) {
            Ok(task) => task,
            Err(error) => {
                start.response().finish_with(error.into());
                start.finish(None, None, Production::Idle);
                return;
            }
        };
        let _ = self.tasks.poll(owner, work, driver);
        start.finish(Some(task), None, Production::Ready);
    }

    fn request(
        &mut self,
        _: &mut app::Turn<'_, '_, 'd, Id<'d, KeyTag<0>>>,
        _: active::Entry<'r>,
        _: &mut Self::Call,
        input: service::Request<'_, 'd>,
        reply: &mut service::Response<'_>,
    ) -> Production {
        reply.finish_with(crate::Status::from_code(crate::Code::Internal));
        drop(input);
        Production::Idle
    }

    fn frame(
        &mut self,
        call: &mut Self::Call,
        frame: message::Frame<'d>,
        reply: &mut service::Response<'_>,
    ) {
        let access = match call.as_ref() {
            Some(task) => self.tasks.access(task),
            None => None,
        };
        match access {
            Some((fiber, wake)) => match fiber.exchange().push(frame) {
                Ok(()) => wake.wake(),
                Err(status) => reply.finish_with(status),
            },
            None => {
                reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                drop(frame);
            }
        }
    }

    fn trailers(
        &mut self,
        call: &mut Self::Call,
        trailers: crate::metadata::Decoded,
        reply: &mut service::Response<'_>,
    ) {
        let access = match call.as_ref() {
            Some(task) => self.tasks.access(task),
            None => None,
        };
        match access {
            Some((fiber, wake)) => match fiber.exchange().close(trailers) {
                Ok(()) => wake.wake(),
                Err(status) => reply.finish_with(status),
            },
            None => {
                reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                drop(trailers);
            }
        }
    }

    fn produce(
        &mut self,
        call: &mut Self::Call,
        _: &mut timers::Output<'_, 'r, 'd, timers::Off>,
        reply: &mut service::Response<'_>,
    ) -> OutputState {
        match call.as_ref() {
            None => {
                reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                OutputState::Complete
            }
            Some(task) => match reply.poll_ready() {
                Err(status) => {
                    reply.finish_with(status);
                    OutputState::Complete
                }
                Ok(ready) => match self.tasks.access(task) {
                    None => {
                        reply.finish_with(crate::Status::from_code(crate::Code::Internal));
                        OutputState::Complete
                    }
                    Some((fiber, wake)) => {
                        let phase = fiber.exchange().drive(ready, reply);
                        if matches!(phase, OutputState::Produced) {
                            wake.wake();
                        }
                        phase
                    }
                },
            },
        }
    }

    fn completed(&mut self, proof: Infallible, _: &mut Self::Call, _: &mut service::Response<'_>) {
        match proof {}
    }

    fn cancel(&mut self, call: &mut Self::Call) {
        if let Some(task) = call.take() {
            self.tasks.discard(task);
        }
    }

    fn has_tasks(&self, owner: Id<'d, KeyTag<0>>) -> bool {
        self.tasks.has_work_for(owner)
    }

    fn poll_tasks(
        &mut self,
        turn: &mut app::Turn<'_, '_, 'd, Id<'d, KeyTag<0>>>,
    ) -> run::drain::Progress {
        let owner = turn.owner();
        let work = turn.work();
        executor::drive(&mut self.tasks, owner, work, turn.driver())
    }
}
