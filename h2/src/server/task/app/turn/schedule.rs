use crate::server::app as semantic;
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire;
use o3::mem::quota;
use sark_core::{
    decode::{self, request},
    manifold::task::app::Runtime,
};
use sark_http::field::metadata::section::rules;

use crate::server::{
    runtime::app::Fault,
    state::Transitions,
    task::{
        Book, Build, Target,
        app::{
            header::admit::Begin,
            turn::{Outcome, Turn, guard::Guard},
        },
        service, works,
    },
};

pub(in crate::server::task::app) trait Schedule<'d, R>:
    works::Family + Begin<'d, R>
where
    R: Runtime<'d>,
{
    fn admit<ID: Identity + 'd, Q, W, A, P>(
        graph: &mut Self::Graph,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<conn::Id<'d, ID>>,
            W: wire::Spec,
        A: service::Select<'d, R>
            + semantic::Application<'d, crate::conn::event::Retirement, conn::Id<'d, ID>>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>;

    fn account(graph: &mut Self::Graph);

    fn has_local<F: rules::Policy>(state: &mut Book<'d, R>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>) -> bool;

    fn is_ready<F: rules::Policy>(state: &mut Book<'d, R>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>) -> bool {
        Self::has_local(state, connection) || connection.ingress().has_event() || state.responses.has_runnable()
    }
}

impl<'d, R, U> Schedule<'d, R> for request::Plain<U>
where
    R: Runtime<'d>,
    R::Head: request::Head<'d, Start = request::Plain<U>>,
    request::Plain<U>: Begin<'d, R>,
{
    fn admit<ID: Identity + 'd, Q, W, A, P>(
        graph: &mut Self::Graph,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<conn::Id<'d, ID>>,
            W: wire::Spec,
        A: service::Select<'d, R>
            + semantic::Application<'d, crate::conn::event::Retirement, conn::Id<'d, ID>>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
    {
        let mut scan = *graph;
        for _ in 0..works::PlainGraph::SLOTS {
            let admitted = match scan.take() {
                works::Plain::Build => turn.build(),
                works::Plain::Task => turn.task(),
                works::Plain::Ingress => turn.ingress(),
                works::Plain::Egress => {
                    let pump = turn.pump();
                    turn.egress(pump)
                }
            };
            match admitted {
                quota::Admission::Item(item) => {
                    *graph = scan;
                    return quota::Admission::Item(item);
                }
                quota::Admission::Empty => {}
                quota::Admission::Exhausted => return quota::Admission::Exhausted,
            }
        }
        quota::Admission::Empty
    }

    fn account(graph: &mut Self::Graph) {
        graph.account(works::Plain::Egress);
    }

    fn has_local<F: rules::Policy>(
        state: &mut Book<'d, R>,
        _: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
    ) -> bool {
        !state.build_ready.is_empty()
    }
}

impl<'d, R, S> Schedule<'d, R> for S
where
    R: Runtime<'d> + decode::Guarded<'d>,
    R::Head: request::Head<'d, Start = S>,
    S: Guard + works::Family<Graph = works::GuardedGraph> + Begin<'d, R>,
{
    fn admit<ID: Identity + 'd, Q, W, A, P>(
        graph: &mut Self::Graph,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<conn::Id<'d, ID>>,
            W: wire::Spec,
        A: service::Select<'d, R>
            + semantic::Application<'d, crate::conn::event::Retirement, conn::Id<'d, ID>>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
    {
        let mut scan = *graph;
        for _ in 0..works::GuardedGraph::SLOTS {
            let admitted = match scan.take() {
                works::Guarded::Admission => turn.admission(),
                works::Guarded::Build => turn.build(),
                works::Guarded::Task => turn.task(),
                works::Guarded::Ingress => turn.ingress(),
                works::Guarded::Egress => {
                    let pump = turn.guarded_pump();
                    turn.egress(pump)
                }
            };
            match admitted {
                quota::Admission::Item(item) => {
                    *graph = scan;
                    return quota::Admission::Item(item);
                }
                quota::Admission::Empty => {}
                quota::Admission::Exhausted => return quota::Admission::Exhausted,
            }
        }
        quota::Admission::Empty
    }

    fn account(graph: &mut Self::Graph) {
        graph.account(works::Guarded::Egress);
    }

    fn has_local<F: rules::Policy>(state: &mut Book<'d, R>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>) -> bool {
        state.can_admit(connection) || !state.build_ready.is_empty()
    }
}
