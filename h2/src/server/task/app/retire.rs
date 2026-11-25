use crate::server::app as semantic;
use std::pin;

use dope::core::driver::route::Identity;
use dope::manifold::app::receive;
use dope::manifold::network::listener::conn::{Id, Retired};
use dope::manifold::network::listener::handler::retire;
use o3::buffer::resident;
use dope::manifold::network::connection::pool::recv::input::Execution;
use sark_core::{decode::request, life::{self, Observer as _}, manifold::task::app::Runtime};

use crate::server::{
    Target,
    runtime::app::App,
    task::{Build, Carrier, Transport, app::turn::schedule::Schedule, service, timers},
};

pub struct Retire;

impl<'d, ID: Identity + 'd, R, W, M, D, P, A> retire::Policy<'d, App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>, ID>
    for Retire
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R> + semantic::Timed<'d, crate::conn::event::Retirement, Id<'d, ID>>,
    W: Execution + 'd,
    receive::Scoped<true>: receive::Mode<W>,
    M: Transport<'d, ID>,
    D: timers::Policy<'d>,
    P: crate::server::runtime::app::Fault<'d, W, A::Failure, ID, Build<A::Build>>,
    <R::Head as request::Head<'d>>::Start: Schedule<'d, R>,
{
    fn select() -> Option<Self> {
        Some(Self)
    }

    fn retire(
        self,
        app: pin::Pin<&mut App<'d, ID, A, W, P, resident::Shared<'d>, (R, M, D)>>,
        state: &mut Carrier<'d, ID, R, M, D, A>,
        conn: Retired<'_, 'd, ID>,
    ) {
        let this = app.project();
        let id = conn.id();
        let Some(observer) = life::Mode::observer(this.mode) else { return; };
        let count = state.http.task_index.len();
        let empty = state.http.task_index.is_empty();
        observer.audit(id, state.http.book.audit(&state.carrier, count, empty));
        observer.observe(life::Event::SessionClosed(id));
    }
}
