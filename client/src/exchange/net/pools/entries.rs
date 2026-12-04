use core::cell;
use std::{mem, num::NonZero};

use dope::{
    core::driver::route::Identity,
    manifold::client::{
        conn,
        port::{self, error::Open},
    },
};
use dope_fiber::reply::{self};
use o3::{
    alloc::{self, array},
    base::{cell::region, time::Positive},
    buffer::pool,
    depot::queue::indexed::lanes::entry,
};

use crate::{
    config::report,
    exchange::{
        net::{self, ReadyQueue as _},
        reuse,
    },
};

#[derive(Clone, Copy)]
pub(super) enum State<P, T> {
    Vacant,
    Admitted(P),
    Connecting(P),
    Ready(P, T),
    Receiving(P, T),
    Closing(P, T),
    Drained(P, T),
}

impl<P: Copy, T: Copy> State<P, T> {
    pub(super) fn current(self) -> Option<(P, T)> {
        match self {
            Self::Ready(position, tag)
            | Self::Receiving(position, tag)
            | Self::Closing(position, tag)
            | Self::Drained(position, tag) => Some((position, tag)),
            Self::Vacant | Self::Admitted(_) | Self::Connecting(_) => None,
        }
    }
}

pub(super) struct Entry<'d, ID: Identity, Tag: Copy, S> {
    pub(super) admission: cell::Cell<reuse::Admission<'d>>,
    pub(super) state: cell::Cell<State<conn::Id<'d, ID>, Tag>>,
    pub(super) report: S,
}

pub(crate) struct Bound<'a, 'd, ID: Identity, Tag: Copy, S> {
    pub(super) entry: &'a Entry<'d, ID, Tag, S>,
    pub(super) tag: Tag,
    pub(super) position: conn::Id<'d, ID>,
}

/// Reserves an admitted generation until activation commits.
/// Its report remains vacant: construction initializes it, and reuse requires
/// the transport's completed retirement proof before admission can begin again.
pub(crate) struct Connection<'a, 'd, ID: Identity, Tag: Copy, S> {
    entry: &'a Entry<'d, ID, Tag, S>,
    position: conn::Id<'d, ID>,
}

impl<'a, 'd, ID: Identity, Tag: Copy, S> Connection<'a, 'd, ID, Tag, S> {
    pub(crate) fn commit(self, tag: Tag) -> Bound<'a, 'd, ID, Tag, S> {
        let this = mem::ManuallyDrop::new(self);
        this.entry.state.set(State::Ready(this.position, tag));
        Bound {
            entry: this.entry,
            tag,
            position: this.position,
        }
    }
}

impl<ID: Identity, Tag: Copy, S> Drop for Connection<'_, '_, ID, Tag, S> {
    fn drop(&mut self) {
        self.entry.state.set(State::Admitted(self.position));
    }
}

impl<'d, ID: Identity, Tag: Copy, S> Bound<'_, 'd, ID, Tag, S> {
    pub(in crate::exchange::net) const fn tag(&self) -> Tag {
        self.tag
    }

    pub(in crate::exchange::net) const fn connection(&self) -> conn::Id<'d, ID> {
        self.position
    }

    pub(crate) const fn position(&self) -> conn::Id<'d, ID> {
        self.position
    }
}

pub(crate) struct Directory<'d, ID: Identity, Tag, S = ()>
where
    Tag: net::PoolTag<'d, ID>,
{
    pub(super) entries: array::raw::Block<Entry<'d, ID, Tag, S>, NonZero<u32>>,
    pub(crate) ready: Tag::Ready,
    pub(super) live: cell::Cell<u32>,
    pub(super) failure: cell::Cell<Option<entry::Error<NonZero<u32>>>>,
}

impl<'d, ID: Identity, Tag: net::PoolTag<'d, ID>, S> Directory<'d, ID, Tag, S> {
    pub(super) fn try_new<E, F>(
        domain: NonZero<u32>,
        ready: Tag::Ready,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error>
    where
        F: report::Policy<E, State<'d> = S>,
    {
        Ok(Self {
            entries: array::raw::Block::try_new(domain, ())?.repeat_with(|| Entry {
                admission: cell::Cell::new(reuse::Admission::Sealed),
                state: cell::Cell::new(State::Vacant),
                report: F::vacant(token),
            }),
            ready,
            live: cell::Cell::new(0),
            failure: cell::Cell::new(None),
        })
    }

    pub(in crate::exchange::net) fn try_activate<R>(
        &self,
        io: &port::Port<'d, pool::Cursor, ID>,
        active: &conn::Activation<'_, 'd, ID, R>,
    ) -> Result<conn::Id<'d, ID>, net::Open> {
        let position = active.connection();
        let Some(entry) = self.entries.get(position.index().into_usize()) else {
            return Err(net::Open::Reply(reply::raw::Error::Lane {
                index: reply::raw::LaneIndex::from_conn(position.lane()),
                capacity: *self.entries.extent(),
            }));
        };
        if !matches!(entry.state.get(), State::Vacant) {
            return Err(net::Open::Transport(Open::Occupied));
        }
        io.try_activate(active).map_err(net::Open::Transport)?;
        entry.state.set(State::Admitted(position));
        Ok(position)
    }

    pub(crate) fn try_connect(
        &self,
        id: conn::Id<'d, ID>,
    ) -> Result<Connection<'_, 'd, ID, Tag, S>, net::Open> {
        let entry = self
            .entries
            .get(id.index().into_usize())
            .ok_or(net::Open::Transport(Open::Unknown))?;
        match entry.state.get() {
            State::Admitted(position) if position == id => {
                entry.state.set(State::Connecting(position));
                Ok(Connection { entry, position })
            }
            State::Vacant | State::Admitted(_) => Err(net::Open::Transport(Open::Unknown)),
            _ => Err(net::Open::Transport(Open::Occupied)),
        }
    }

    pub(super) fn entry(&self, id: conn::Id<'d, ID>) -> Option<Bound<'_, 'd, ID, Tag, S>> {
        let bound = self.at(id.index().into_usize())?;
        (bound.connection() == id).then_some(bound)
    }

    pub(super) fn at(&self, index: usize) -> Option<Bound<'_, 'd, ID, Tag, S>> {
        let entry = self.entries.get(index)?;
        let (position, tag) = entry.state.get().current()?;
        Some(Bound {
            entry,
            tag,
            position,
        })
    }

    pub(crate) fn try_current(
        &self,
        id: conn::Id<'d, ID>,
    ) -> Result<Bound<'_, 'd, ID, Tag, S>, net::Open> {
        self.entry(id).ok_or(net::Open::Transport(Open::Unknown))
    }

    pub(super) fn schedule(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, Tag, S>,
    ) -> Option<Tag> {
        let entry = bound.entry;
        if !matches!(entry.state.get(), State::Ready(..)) || !entry.admission.get().can_queue() {
            return None;
        }
        if self.failure.get().is_none()
            && let Err(cause) = self.ready.push_back(token, bound)
        {
            self.failure.set(Some(cause));
        }
        Some(bound.tag)
    }

    pub(super) fn pop_ready(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        tag: Tag,
    ) -> Result<Option<usize>, entry::Error<NonZero<u32>>> {
        match self.failure.get() {
            Some(cause) => Err(cause),
            None => Ok(self.ready.pop_front(token, tag)),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.live.get() as usize
    }

    pub(crate) fn idle_window(&self, lane: usize) -> Option<Positive> {
        self.entries
            .get(lane)
            .and_then(|entry| entry.admission.get().idle_window())
    }
}
