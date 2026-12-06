use crate::{
    server::{
        self,
        app::Response,
        task::{self, timers::Transitions, works::Router},
    },
    stream,
};
use dope::{
    core::driver::{
        route::Identity,
        schedule::{
            app::Work,
            ready::{Target, task::owner},
        },
    },
    manifold::network::listener::conn,
};
use o3::depot::array::Index;
use sark_core::{
    life::{self, exchange},
    manifold::stream::Boundary,
};

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, O, M, P, C = server::Config> {
    pub owner: O,
    pub limits: &'meta C,
    pub work: Work<'work, 'd>,
    pub wake: Target<'d>,
    pub mode: &'meta mut M,
    pub report: &'meta mut P,
}

impl<C: Copy, M: life::Mode<C, stream::Key>, P> Turn<'_, '_, '_, C, M, P> {
    pub(in crate::server::task) fn observe_head(
        &mut self,
        key: stream::Key,
        boundary: Boundary,
        admitted: bool,
    ) {
        let call = exchange::Id::new(self.owner, key);
        if admitted {
            self.mode.observe(life::Event::HeadAdmitted(call));
        }
        if boundary == Boundary::End {
            self.mode.observe(life::Event::InputFinished(call));
        }
    }
}

impl<'d, ID, M, P> Turn<'_, '_, 'd, conn::Id<'d, ID>, M, P>
where
    ID: Identity + 'd,
    M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: Response<exchange::Id<conn::Id<'d, ID>, stream::Key>>,
{
    pub fn can_dispatch<R: task::raw::Worker<'d, ID>>(
        &self,
        router: &Router<'_, R, R::Registry, R::Index>,
        book: &task::raw::Requests<R::Incoming, 9>,
        boundary: Boundary,
    ) -> bool {
        use crate::server::task::works::raw::Schedule;

        if matches!(boundary, Boundary::More) {
            return false;
        }
        let rows = &book.requests;
        let queued = !rows.is_empty()
            && (rows.has_runnable()
                || !rows.is_vacant(Index::at::<7>())
                || (R::Work::GUARDED && !rows.is_vacant(Index::at::<8>())));
        let scope = owner::Scope::Exact(owner::Owner::from(self.owner));
        !queued && (R::task_count(router.index) == 0 || !router.core.as_ref().has_work(scope))
    }
}
