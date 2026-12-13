//! HTTP/3 request admission and execution-neutral lifecycle state.

use std::mem;

use dope_quic::{
    conn::stream::resident,
    wire::stream::{self, Kind},
};
use o3::{buffer::segments, depot::arena::slab::key};
use sark_core::{body::flow::Failure, manifold::duplex::machine};

use crate::{frame::ErrorCode, stream::Target};

pub(in crate::manifold) mod exchange;

#[derive(Debug)]
pub enum Tag {}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::manifold) struct Identity {
    local: resident::Local,
}

impl Identity {
    pub(in crate::manifold) const fn new(local: resident::Local) -> Option<Self> {
        if matches!(local.id().kind(), Kind::ClientBidi) {
            Some(Self { local })
        } else {
            None
        }
    }

    pub(in crate::manifold) const fn stream_id(self) -> stream::Id {
        self.local.id()
    }

    pub(in crate::manifold) const fn local(self) -> resident::Local {
        self.local
    }

    pub(in crate::manifold) fn entry(self) -> Option<key::Handle<Tag>> {
        let raw = self.local.key().raw().checked_add(u64::from(u32::MAX))?;
        key::Parts::from_raw(raw).map(key::Handle::from_parts)
    }

    pub(in crate::manifold) fn id(self) -> Option<Id> {
        Some(Id::from_entry(self, self.entry()?))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Id {
    identity: Identity,
    entry: key::Handle<Tag>,
}

impl Id {
    pub(in crate::manifold) const fn from_entry(id: Identity, entry: key::Handle<Tag>) -> Self {
        Self {
            identity: id,
            entry,
        }
    }

    pub(in crate::manifold) const fn local(self) -> resident::Local {
        self.identity.local()
    }

    pub(in crate::manifold) const fn identity(self) -> Identity {
        self.identity
    }

    pub(in crate::manifold) const fn stream_id(self) -> stream::Id {
        self.identity.stream_id()
    }

    pub(in crate::manifold) const fn target(self) -> Target {
        let local = self.identity.local();
        Target::resident(local.id(), local.key())
    }

    pub(in crate::manifold) const fn entry(self) -> key::Handle<Tag> {
        self.entry
    }
}

const _: () = {
    assert!(mem::size_of::<Identity>() == mem::size_of::<resident::Local>());
    assert!(
        mem::size_of::<Id>()
            == mem::size_of::<resident::Local>() + mem::size_of::<key::Handle<Tag>>()
    );
};

/// One refused request, classified at its rejection site.
#[derive(Debug)]
pub(in crate::manifold) enum Error {
    Segments(segments::Error),
    Duplex(machine::FinishError),
}

impl Error {
    pub(in crate::manifold) fn code(&self) -> ErrorCode {
        match self {
            Self::Segments(error) => ErrorCode::CODES.reject(error.reject()),
            Self::Duplex(machine::FinishError::Finished | machine::FinishError::Closed) => {
                ErrorCode::Message
            }
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() <= 8 * mem::size_of::<usize>());
    assert!(mem::align_of::<Error>() == mem::align_of::<usize>());
};
