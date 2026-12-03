//! HTTP/3 request admission and execution-neutral lifecycle state.

use std::mem;

use dope_quic::{
    conn::stream::resident,
    wire::stream::{self, Kind},
};
use o3::{
    buffer::segments,
    depot::arena::{
        hash::{errors, runtime},
        slab::key,
    },
};
use sark_core::{
    body::{self, credit},
    duplex::machine,
};

use crate::{frame::ErrorCode, manifold::Phase, stream::Target};

pub(in crate::manifold) mod duplex;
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
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Id {
    identity: Identity,
    entry: key::Handle<runtime::Domain<Tag>>,
}

impl Id {
    pub(in crate::manifold) const fn from_entry(
        id: Identity,
        entry: key::Handle<runtime::Domain<Tag>>,
    ) -> Self {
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

    pub(in crate::manifold) const fn slot(self) -> u32 {
        self.entry.index()
    }

    pub(in crate::manifold) const fn entry(self) -> key::Handle<runtime::Domain<Tag>> {
        self.entry
    }
}

const _: () = {
    assert!(mem::size_of::<Identity>() == mem::size_of::<resident::Local>());
    assert!(
        mem::size_of::<Id>()
            == mem::size_of::<resident::Local>()
                + mem::size_of::<key::Handle<runtime::Domain<Tag>>>()
    );
};

/// One refused request, classified at its rejection site.
/// Phase-only rejection sites map every observed phase to the same internal failure.
#[derive(Debug)]
pub(in crate::manifold) enum Error {
    Lookup(errors::Lookup<Tag>),
    Identity,
    Body(body::Error),
    Segments(segments::Error),
    Duplex(machine::FinishError),
    Dispatch,
}

impl Error {
    pub(in crate::manifold) fn code(self) -> ErrorCode {
        match self {
            Self::Segments(
                segments::Error::SegmentCapacity(_)
                | segments::Error::ChainCapacity(_)
                | segments::Error::Retain(_),
            ) => ErrorCode::ExcessiveLoad,
            Self::Body(error) => ErrorCode::from(&error),
            Self::Duplex(machine::FinishError::Finished | machine::FinishError::Closed) => {
                ErrorCode::Message
            }
            Self::Segments(
                segments::Error::Count(_)
                | segments::Error::Logical(_)
                | segments::Error::Resident(_)
                | segments::Error::Boundary(_),
            )
            | Self::Lookup(_)
            | Self::Identity
            | Self::Dispatch => ErrorCode::Internal,
        }
    }
}

impl From<credit::Error> for Error {
    fn from(error: credit::Error) -> Self {
        Self::Body(body::Error::Credit(error))
    }
}

impl From<body::Error> for Error {
    fn from(error: body::Error) -> Self {
        Self::Body(error)
    }
}

impl From<machine::FinishError> for Error {
    fn from(error: machine::FinishError) -> Self {
        Self::Duplex(error)
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() <= 8 * mem::size_of::<usize>());
    assert!(mem::align_of::<Error>() == mem::align_of::<usize>());
};

pub(in crate::manifold) enum Push {
    Consumed,
    Building,
    Queued,
    Handled,
    Rejected(Error),
    Inactive { phase: Phase },
    Failed(Error),
}
