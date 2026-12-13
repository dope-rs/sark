use std::marker::PhantomData;

use dope::{
    core::driver::route::Identity,
    manifold::client::{
        conn::{Activation, Id},
        port::{self, error::Open},
    },
};
use dope_fiber::reply::store;
use o3::{base::cell::region, buffer::pool, depot::queue::links};

use crate::{
    config::report,
    conn::connect,
    exchange::net::{
        self,
        pools::{Pool, State},
        reuse,
    },
};

pub(super) mod bound;
pub(super) mod claim;

pub(crate) struct Connection<
    's,
    'turn,
    'd,
    ID: Identity,
    Tag: net::PoolTag<'d, ID>,
    E,
    F: report::Policy<E>,
> {
    owner: &'s Pool<'d, ID, Tag, E, F>,
    id: Id<'d, ID>,
    index: links::raw::Key<'d, Tag::Path>,
    turn: PhantomData<&'turn mut region::Token<region::Identity<'d>>>,
}

impl<'s, 'turn, 'd, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::Policy<E>>
    Connection<'s, 'turn, 'd, ID, Tag, E, F>
{
    pub(crate) fn try_activate<R>(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        io: &port::Port<'d, pool::Cursor, ID>,
        active: &Activation<'_, 'd, ID, R>,
    ) -> Result<(), connect::Open> {
        let index = store::LaneIndex::from_conn(active.lane());
        let Some((key, entry)) = owner.entries.select(index.get()) else {
            return Err(connect::Open::Reply(store::Error::Lane {
                index,
                capacity: owner.responses.capacity(),
            }));
        };
        if !matches!(entry.state.get(), State::Vacant) {
            return Err(connect::Open::Transport(Open::Occupied));
        }
        io.try_activate(active).map_err(connect::Open::Transport)?;
        entry.state.set(State::Admitted(active.connection()));
        owner.responses.lane(key).bind_retire(active.ready());
        Ok(())
    }

    pub(crate) fn reserve(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        id: Id<'d, ID>,
        _token: &'turn mut region::Token<region::Identity<'d>>,
    ) -> Result<Self, connect::Open> {
        let (index, entry) = owner
            .entries
            .select(id.index().into_usize())
            .ok_or(connect::Open::Transport(Open::Unknown))?;
        match entry.state.get() {
            State::Admitted(position) if position == id => Ok(Self {
                owner,
                id,
                index,
                turn: PhantomData,
            }),
            State::Vacant | State::Admitted(_) => Err(connect::Open::Transport(Open::Unknown)),
            _ => Err(connect::Open::Transport(Open::Occupied)),
        }
    }

    pub(crate) fn connect(self, tag: Tag, access: reuse::Admission<'d>) {
        let bound = self.owner.bind(self.index, tag);
        let entry = bound.entry();
        entry.state.set(State::Ready(self.id, tag));
        self.owner.live.set(self.owner.live.get() + 1);
        bound.lane().activate();
        entry.admission.set(access);
        if access.can_queue() {
            bound.enqueue();
        }
    }
}
