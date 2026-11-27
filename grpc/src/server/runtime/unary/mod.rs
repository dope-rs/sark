//! Unary tasks over one exact driver-domain scheduler.
use core::task::Poll;

use dope::{core::driver::route::KeyTag, manifold::network::listener::conn::Id};
use dope_fiber::{abi, context, context::wake::RootWaker, task::storage::set};
use sark_h2::server::app;

use crate::{
    protocol::request,
    server::{
        runtime::{
            executor, run,
            state::{self, active},
        },
        service::{
            self,
            handler::{Production, unary},
            task::unary::Handler,
            timers,
        },
    },
};

mod domain;
pub use domain::Domain;

#[doc(hidden)]
#[pin_project::pin_project]
pub struct Unary<'r, F> {
    #[pin]
    task: F,
    entry: active::Entry<'r>,
}

impl<'r, F> Unary<'r, F> {
    const fn new(task: F, entry: active::Entry<'r>) -> Self {
        Self { task, entry }
    }
}

impl<'r, 'd, F: abi::Fiber<'d>> abi::Fiber<'d> for Unary<'r, F> {
    type Output = F::Output;
    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (owner, admit) = call.into_admit();
        let this = owner.project();
        // SAFETY: this sole owner delegates each unfinished poll to the same pinned child.
        let result = unsafe { context::raw::Live::new(this.task) }.admitted(admit);
        if result.is_ready() {
            this.entry.output();
        }
        result
    }
}

type Call<'s, 'd> = Option<set::Id<'s, 'd, Domain>>;

pub struct Work<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> {
    user: &'life H,
    codec: H::Codec,
    tasks: executor::Tasks<'brand, 's, 'd, Domain, Unary<'r, H::Task<'life, 'd>>>,
}

impl<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> Work<'brand, 's, 'r, 'life, 'd, H> {
    pub(in crate::server) fn new(
        user: &'life H,
        tasks: executor::Tasks<'brand, 's, 'd, Domain, Unary<'r, H::Task<'life, 'd>>>,
    ) -> Self {
        Self {
            user,
            codec: H::Codec::default(),
            tasks,
        }
    }
}

impl<'brand, 's, 'r, 'life, 'd: 'life, H: Handler + 'life> run::Business<'r, 'd, Id<'d, KeyTag<0>>>
    for Work<'brand, 's, 'r, 'life, 'd, H>
{
    type Call = Call<'brand, 'd>;
    type Timer = timers::Off;
    type Storage = state::Store<'r, 'd, Self::Call, Self::Timer>;
    type Request = Poll<()>;
    type Completion = ();
    const BUFFERED: bool = true;
    const TASKS: bool = true;
    const COMPLETION: Option<()> = Some(());

    fn start(
        &mut self,
        _: &mut app::Turn<'_, '_, 'd, Id<'d, KeyTag<0>>>,
        head: request::Head,
        start: run::Start<'_, 'r, '_, 'd, Self::Call>,
    ) {
        start.finish(None, Some(head), Production::Idle);
    }

    fn request(
        &mut self,
        turn: &mut app::Turn<'_, '_, 'd, Id<'d, KeyTag<0>>>,
        entry: active::Entry<'r>,
        call: &mut Self::Call,
        input: service::Request<'_, 'd>,
        output: &mut service::Response<'_>,
    ) -> Poll<()> {
        let input = match unary::own(&mut self.codec, input) {
            Ok(input) => input,
            Err(status) => {
                output.finish_with(status);
                return Poll::Ready(());
            }
        };
        if call.is_some() {
            output.finish_with(crate::Status::from_code(crate::Code::Internal));
            return Poll::Ready(());
        }
        let owner = turn.owner();
        let parent = turn.wake();
        let work = turn.work();
        let driver = turn.driver();
        let fiber = Unary::new(self.user.unary(driver.driver_ref().timer(), input), entry);
        let task = match self.tasks.try_insert(fiber, RootWaker::from(parent), owner) {
            Ok(task) => task,
            Err(error) => {
                output.finish_with(error.into());
                return Poll::Ready(());
            }
        };
        let _ = self.tasks.poll(owner, work, driver);
        match self.tasks.done(task) {
            Ok(mut done) => {
                entry.clear_output();
                done.get_mut().apply(&mut self.codec, output);
                done.discard();
                Poll::Ready(())
            }
            Err(task) => {
                *call = Some(task);
                Poll::Pending
            }
        }
    }

    fn completed(&mut self, (): (), call: &mut Self::Call, output: &mut service::Response<'_>) {
        let complete = match call.take() {
            Some(task) => match self.tasks.done(task) {
                Ok(mut done) => {
                    done.get_mut().apply(&mut self.codec, output);
                    done.discard();
                    true
                }
                Err(task) => {
                    *call = Some(task);
                    false
                }
            },
            None => false,
        };
        if !complete {
            output.finish_with(crate::Status::from_code(crate::Code::Internal));
        }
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

    fn completion_released(&mut self) {
        self.tasks.wake_next();
    }
}
