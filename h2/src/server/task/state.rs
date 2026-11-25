use dope::{
    core::driver::route::Identity,
    manifold::network::listener::{conn::Id, handler},
};
use sark_core::manifold::{schedule, task::app::Runtime};

use crate::{
    conn::event,
    server::{
        app,
        runtime::{self, output::{self, flush::End}},
        task::{Book, Target, registry, service, timers},
    },
};

pub struct State<'d, R: Runtime<'d>, D: timers::Policy<'d>> {
    pub(in crate::server::task) book: Book<'d, R>,
    pub(in crate::server::task) task_index: registry::Index,
    pub(in crate::server::task) deadlines: D::State,
}

impl<'d, ID, R, M, D, A>
    runtime::app::State<'d, ID, A, (R, M, D)>
where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    <R::Head as sark_core::decode::request::Head<'d>>::Start: crate::server::task::works::Family,
    D: timers::Policy<'d>,
    A: service::Select<'d, R> + app::Application<'d, event::Retirement, Id<'d, ID>>,
{
    pub(in crate::server::task) fn activity(
        &self,
        service: schedule::Quiescence,
    ) -> schedule::Quiescence {
        if self.http.task_index.is_empty()
            && self.http.book.incoming.is_empty()
            && self.http.book.responses.is_empty()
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

impl<'d, ID, R, M, D, A> output::State<'d>
    for runtime::app::State<'d, ID, A, (R, M, D)>
where
    ID: Identity + 'd,
    R: Runtime<'d, Target = Target<'d, ID>>,
    <R::Head as sark_core::decode::request::Head<'d>>::Start: crate::server::task::works::Family,
    D: timers::Policy<'d>,
    A: service::Select<'d, R> + app::Application<'d, event::Retirement, Id<'d, ID>>,
{
    type Fields = A::Fields;
    type Evidence = event::Retirement;

    fn protocol(&mut self) -> &mut runtime::Connection<'d, A, event::Retirement> {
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
