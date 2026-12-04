use dope::{core::driver::route::Identity, manifold::client::conn};
use dope_fiber::reply;
use o3::depot;

use super::{Pool, entries::Entry};
use crate::{
    config::report,
    exchange::{net, request},
};

impl<'d, ID: Identity, Tag, E, F> Pool<'d, ID, Tag, E, F>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::Policy<E>,
{
    pub(crate) fn lane(
        &self,
        position: conn::Id<'d, ID>,
    ) -> reply::raw::Lane<
        '_,
        'd,
        net::Outcome<'d, F::Stored>,
        reply::usage::Usage,
        net::Outcome<'d, F::Stored>,
        request::Kind,
    > {
        // Every caller uses this directory's admitted generation. Its immutable
        // entry count is the capacity of this same reply arena.
        reply::raw::Arena::lane(unsafe {
            depot::raw::Proof::new((
                &self.responses,
                reply::raw::LaneIndex::from_conn(position.lane()),
            ))
        })
    }

    pub(super) fn released(
        &self,
        released: reply::raw::Released,
    ) -> &Entry<'d, ID, Tag, F::State<'d>> {
        // Released came from this pool's arena; both arrays use its exact capacity.
        unsafe { &*self.directory.entries.as_ptr().add(released.index().get()) }
    }
}
