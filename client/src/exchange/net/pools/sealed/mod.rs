use std::num::NonZero;

use dope::{
    core::driver::route::Identity,
    manifold::client::{
        conn::{Activation, Id},
        port::{self, error::Open},
    },
};
use dope_fiber::reply;
use o3::{alloc::array, base::cell::region, buffer::pool};

use crate::{
    config::report,
    conn::connect,
    exchange::net::{
        self,
        pools::{Bound, Pool, State},
        reuse,
    },
};

pub(super) mod bound;

/// The lane comes from this pool's response arena or its admitted connection.
/// Both arrays retain their original common extent.
fn row<T>(rows: &array::raw::Block<T, NonZero<u32>>, lane: reply::raw::LaneIndex) -> &T {
    unsafe { rows.get_unchecked(lane.get()) }
}

pub(crate) struct Connection<
    's,
    'turn,
    'd,
    ID: Identity,
    Tag: net::PoolTag<'d, ID>,
    E,
    F: report::raw::Policy<E>,
> {
    owner: &'s Pool<'d, ID, Tag, E, F>,
    id: Id<'d, ID>,
    token: &'turn mut region::Token<region::Identity<'d>>,
}

impl<'s, 'turn, 'd, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::raw::Policy<E>>
    Connection<'s, 'turn, 'd, ID, Tag, E, F>
{
    pub(crate) fn try_activate<R>(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        io: &port::Port<'d, pool::Cursor, ID>,
        active: &Activation<'_, 'd, ID, R>,
    ) -> Result<(), connect::Open> {
        let lane = owner
            .responses
            .try_lane(reply::raw::LaneIndex::from_conn(active.lane()))
            .map_err(connect::Open::Reply)?;
        let entry = row(&owner.entries, lane.index());
        if !matches!(entry.state.get(), State::Vacant) {
            return Err(connect::Open::Transport(Open::Occupied));
        }
        io.try_activate(active).map_err(connect::Open::Transport)?;
        entry.state.set(State::Admitted(active.connection()));
        lane.bind_retire(active.ready());
        Ok(())
    }

    pub(crate) fn reserve(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        id: Id<'d, ID>,
        token: &'turn mut region::Token<region::Identity<'d>>,
    ) -> Result<Self, connect::Open> {
        let entry = owner
            .entries
            .get(id.index().into_usize())
            .ok_or(connect::Open::Transport(Open::Unknown))?;
        match entry.state.get() {
            State::Admitted(position) if position == id => Ok(Self { owner, id, token }),
            State::Vacant | State::Admitted(_) => Err(connect::Open::Transport(Open::Unknown)),
            _ => Err(connect::Open::Transport(Open::Occupied)),
        }
    }

    pub(crate) fn connect(self, tag: Tag, access: reuse::Admission<'d>) {
        let bound = Bound {
            owner: self.owner,
            id: self.id,
            tag,
        };
        let entry = bound.entry();
        entry.state.set(State::Ready(self.id, tag));
        self.owner.live.set(self.owner.live.get() + 1);
        bound.lane().activate(self.token);
        entry.admission.set(access);
        if access.can_queue() {
            bound.enqueue();
        }
    }
}
