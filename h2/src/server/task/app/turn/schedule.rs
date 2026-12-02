use crate::server::app as semantic;
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire;
use o3::mem::quota;
use sark_http::field::metadata::section::rules;

use crate::server::{
    runtime::app::Fault,
    state::Transitions,
    task::{
        Build, Requests, TaskCases, Worker,
        app::turn::{Outcome, Turn},
        works,
    },
};

pub trait Schedule<'d, ID: Identity + 'd, R: Worker<'d, ID>>: Default {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P, G>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: TaskCases<'d, ID>,
        Q: Transitions<conn::Id<'d, ID>>,
        W: wire::Spec,
        A: semantic::Select<'d, R, G>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>;

    fn account(graph: &mut Self);

    fn has_local<F: rules::Policy>(
        state: &mut Requests<'d, R, 9>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
    ) -> bool;

    fn is_ready<F: rules::Policy>(
        state: &mut Requests<'d, R, 9>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
    ) -> bool {
        Self::has_local(state, connection)
            || connection.ingress().has_event()
            || state.requests.has_runnable()
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::PlainGraph {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P, G>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: TaskCases<'d, ID>,
        Q: Transitions<conn::Id<'d, ID>>,
        W: wire::Spec,
        A: semantic::Select<'d, R, G>,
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

    fn account(graph: &mut Self) {
        graph.account(works::Plain::Egress);
    }

    fn has_local<F: rules::Policy>(
        state: &mut Requests<'d, R, 9>,
        _: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
    ) -> bool {
        !state
            .requests
            .is_vacant(o3::depot::array::Index::<9>::at::<7>())
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::GuardedGraph {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, W, A, P, G>,
    ) -> quota::Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: TaskCases<'d, ID>,
        Q: Transitions<conn::Id<'d, ID>>,
        W: wire::Spec,
        A: semantic::Select<'d, R, G>,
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

    fn account(graph: &mut Self) {
        graph.account(works::Guarded::Egress);
    }

    fn has_local<F: rules::Policy>(
        state: &mut Requests<'d, R, 9>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            F,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
    ) -> bool {
        state.can_admit(connection)
            || !state
                .requests
                .is_vacant(o3::depot::array::Index::<9>::at::<7>())
    }
}
