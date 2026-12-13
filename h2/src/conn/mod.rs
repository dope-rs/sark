use core::mem;

use crate::InlineData;

use dope::core::{
    Errno,
    driver::schedule::ready::node::{self, owner},
};
use dope_fiber::task::storage::fixed::schedule::queue;
use o3::{alloc, depot::capacity};
use sark_core::manifold::schedule;
use sark_http::field::metadata::hpack::decode::HeaderPhase;

use crate::{
    Endpoint,
    frame::numbers,
    stream::{Id, State},
};

pub mod build;
pub mod config;
mod error;
pub mod event;
pub(crate) mod ingress;
pub mod machine;
pub mod outputs;
pub mod registry;

pub use error::Error;

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Build {
    Entropy(Errno),
    Streams(alloc::Error),
    Ingress(build::Ingress),
    Egress(build::Egress),
}

/// Exact reason a stream could not enter the fixed connection registry.
#[derive(PartialEq, Eq, Debug)]
pub enum Admission {
    Duplicate(Id),
    Full {
        stream: Id,
        used: capacity::Count,
        limit: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Binding {
    Full,
    Bound,
    Held,
    Outside,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Install {
    Binding(Binding),
    Quota,
    Task(node::Error),
    Owner(owner::Error),
    Exhausted,
}

impl Binding {
    pub(crate) const fn code(self) -> numbers::ErrorCode {
        match self {
            Self::Full => numbers::ErrorCode::RefusedStream,
            Self::Bound | Self::Held | Self::Outside => numbers::ErrorCode::InternalError,
        }
    }
}

impl<T> From<queue::Error<T>> for Install {
    fn from(error: queue::Error<T>) -> Self {
        match error {
            queue::Error::Task(error) => Self::Task(error),
            queue::Error::IdentityExhausted => Self::Exhausted,
            queue::Error::Owner(error) => Self::Owner(match error {
                queue::OwnerError::Foreign { owner } => owner::Error::Foreign {
                    lane: owner.lane(),
                    generation: owner.generation(),
                },
                queue::OwnerError::Stale { owner, current } => owner::Error::Stale {
                    lane: owner.lane(),
                    generation: owner.generation(),
                    current,
                },
            }),
        }
    }
}

/// Exact violation observed while sequencing a CONTINUATION chain.
#[derive(PartialEq, Eq, Debug)]
pub enum Continuation {
    Type(u8),
    Stream { expected: Id, actual: Id },
    Empty(Id),
    Unexpected(Id),
    Limit { actual: u32, limit: u32 },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct HeaderState {
    pub expected: HeaderPhase,
    pub actual: HeaderPhase,
}

/// Exact HTTP/2 rule violated by a connection operation.
#[derive(PartialEq, Eq, Debug)]
pub enum Protocol {
    Idle(Id),
    WindowUpdate {
        stream: Id,
        state: State,
    },
    Peer {
        actual: Id,
        last: Id,
        endpoint: Endpoint,
    },
    Push(Push),
    Association(Association),
    GoAway {
        last: Id,
        actual: Id,
    },
}

/// Exact reason an inbound PUSH_PROMISE is forbidden.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Push {
    Server,
    Disabled,
}

/// Exact reason a stream cannot associate a pushed response.
#[derive(PartialEq, Eq, Debug)]
pub enum Association {
    Role { stream: Id, endpoint: Endpoint },
    Peer(Id),
    State { stream: Id, state: State },
    Idle(Id),
    Tunnel(Id),
}

/// The resource that prevented an outbound DATA transaction from committing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataBlock {
    ConnectionFlow,
    StreamFlow,
    Egress,
}

#[derive(Default)]
pub struct Sent {
    pub bytes: usize,
    pub blocked: Option<DataBlock>,
}

impl From<DataBlock> for Sent {
    fn from(block: DataBlock) -> Self {
        Self {
            bytes: 0,
            blocked: Some(block),
        }
    }
}

impl From<outputs::Full> for DataBlock {
    fn from(_: outputs::Full) -> Self {
        Self::Egress
    }
}

impl schedule::Block for DataBlock {
    fn wait(self) -> schedule::Wait {
        match self {
            Self::ConnectionFlow => schedule::Wait::Connection,
            Self::StreamFlow => schedule::Wait::Stream,
            Self::Egress => schedule::Wait::Egress,
        }
    }
}

/// Connection security bound for peer-initiated stream resets.
/// Cancellation-heavy callers must rotate before crossing it.
pub const MAX_PEER_RESETS_PER_CONNECTION: u32 = 100;

const _: () = {
    assert!(mem::size_of::<Admission>() <= 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Continuation>() <= 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<HeaderPhase>() == 1);
    assert!(mem::size_of::<HeaderState>() == 2);
    assert!(mem::size_of::<Protocol>() <= 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Association>() <= 2 * mem::size_of::<usize>());
};
