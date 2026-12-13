use dope::{
    core::driver::{
        route::{Identity, KeyTag},
        schedule::ready,
    },
    manifold::client::conn,
};
use o3::{
    alloc,
    depot::{arena::linked::fifo, map::keyed::exact::Index},
};

use std::cell::Cell;

use crate::client::{receive, state::calls::Target};

pub(in crate::client::manifold) mod sealed;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Key {
    pub(in crate::client::manifold) stream: crate::Key,
    pub(in crate::client::manifold) target: Option<Target>,
}

impl From<(crate::Key, receive::UnaryKey)> for Key {
    fn from((stream, key): (crate::Key, receive::UnaryKey)) -> Self {
        Self {
            stream,
            target: Some(Target::Unary(key)),
        }
    }
}

impl From<(crate::Key, receive::StreamKey)> for Key {
    fn from((stream, key): (crate::Key, receive::StreamKey)) -> Self {
        Self {
            stream,
            target: Some(Target::Streaming(key)),
        }
    }
}

impl From<(crate::Key, ())> for Key {
    fn from((stream, ()): (crate::Key, ())) -> Self {
        Self {
            stream,
            target: None,
        }
    }
}

impl Key {
    fn index(self, offset: usize, claims: usize) -> usize {
        match self.target {
            Some(Target::Unary(key)) => key.slot().index(),
            Some(Target::Streaming(key)) => key.slot(offset).index(),
            None => claims + self.stream.index(),
        }
    }
}

/// The native empty-front result, consumed before another queue operation.
pub(in crate::client::manifold) struct Empty<'a, 'd, ID: Identity>(&'a Queue<'d, ID>);

type Owner<'d, ID> = (conn::Id<'d, ID>, Key);

pub(in crate::client::manifold) struct Queue<'d, ID: Identity> {
    entries: fifo::Residents<Owner<'d, ID>>,
    offset: usize,
    claims: usize,
    pub(in crate::client::manifold) ready: Cell<Option<ready::Target<'d>>>,
}

impl<'d, ID: Identity> Queue<'d, ID> {
    pub(in crate::client::manifold) fn try_new(
        claims: usize,
        calls: usize,
        offset: usize,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: fifo::Residents::try_new(
                claims.checked_add(calls).ok_or(alloc::Error::Overflow)?,
            )?,
            offset,
            claims,
            ready: Cell::new(None),
        })
    }

    pub(in crate::client::manifold) fn ready(&self, ready: ready::Target<'d>) {
        self.ready.set(Some(ready));
    }
}

const _: () = {
    assert!(fifo::Residents::<Owner<'static, KeyTag<0>>>::SLOT_SIZE <= 80);
};
