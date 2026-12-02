use dope::{core::driver::route::Identity, manifold::network::listener::handler};
use sark_core::manifold::schedule;

use crate::{
    conn::event,
    server::{
        app,
        runtime::{
            self,
            output::{self, End},
        },
        task::{Requests, registry, timers},
    },
};

pub struct State<
    'd,
    ID: Identity + 'd,
    R: crate::server::task::Worker<'d, ID>,
    D: timers::Policy<'d>,
> {
    pub(in crate::server::task) book: Requests<'d, R, 9>,
    pub(in crate::server::task) task_index: registry::Index<R::Task>,
    pub(in crate::server::task) deadlines: D::State,
}

impl<'d, ID, R, M, D, A, G> runtime::app::State<'d, ID, A, (R, M, D), G>
where
    ID: Identity + 'd,
    R: crate::server::task::Worker<'d, ID>,
    D: timers::Policy<'d>,
    A: app::Select<'d, R, G>,
{
    pub(in crate::server::task) fn activity(
        &self,
        service: schedule::Quiescence,
    ) -> schedule::Quiescence {
        if self.http.task_index.is_empty()
            && self.http.book.requests.is_empty()
            && self.carrier.status().active_len() == 0
            && matches!(service, schedule::Quiescence::Quiet)
        {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    pub(in crate::server::task) fn finish_drain(
        &mut self,
        service: schedule::Quiescence,
    ) -> handler::Drain {
        if self.carrier.status().is_draining() {
            let activity = self.activity(service);
            self.carrier.control().finish(activity);
        }
        match self.carrier.status().is_closing() {
            true => handler::Drain::Complete,
            false => handler::Drain::Pending,
        }
    }
}

impl<'d, ID, R, M, D, A, G> output::State<'d> for runtime::app::State<'d, ID, A, (R, M, D), G>
where
    ID: Identity + 'd,
    R: crate::server::task::Worker<'d, ID>,
    D: timers::Policy<'d>,
    A: app::Select<'d, R, G>,
{
    type Fields = A::Fields;
    type Evidence = event::Retirement;

    fn protocol(&mut self) -> &mut runtime::Connection<'d, A, event::Retirement, G> {
        &mut self.carrier
    }

    fn settle(&mut self) -> End {
        if self.carrier.status().is_closing() {
            End::Close
        } else {
            End::Keep
        }
    }
}
