//! Fiber-free manifold integration for HTTP/3 over dope-quic.
use std::{marker, mem, num};

use crate::conn::io::replies::Pending;
use conn::{
    scope, stream,
    stream::resident::{Attach, Foreign, Handle, Key, Local, Origin, Owner, Stale},
};
use dope_quic::{
    conn,
    conn::stream::{event::Item, recv::credit},
    errors,
    stream::{Recv, Retain},
    wire::stream::{Direction, Id, Kind},
};
use encoder::pending::Initial;
use o3::mem::slot;
use sark_core::life;
use sark_http::{
    field::metadata::{block, section::rules},
    owner::cause,
};

use crate::{
    conn::{
        event, io,
        io::{ingress::schedule::Status, write::Gate},
    },
    frame,
    link::Pump,
    manifold::flow::report,
};

mod credits;
pub mod encoder;
mod error;
pub mod flow;
pub mod owners;
pub mod requests;
pub mod server;
mod session;

pub use error::Error;
pub use session::Session;

type Staged<'out, 'd, M> = slot::Occupied<'out, Pending<'d, Initial<M>>>;
type Dispatched<T> = Result<T, Result<frame::ErrorCode, crate::conn::Error>>;

#[derive(Debug)]
pub enum Credit {
    Capacity {
        stream_id: Id,
        credit: credit::Detached<false>,
    },
    Mismatch {
        stream_id: Id,
        held: usize,
        credit: credit::Detached<false>,
    },
    Missing {
        stream_id: Id,
        requested: num::NonZero<usize>,
    },
    Insufficient {
        stream_id: Id,
        requested: num::NonZero<usize>,
        held: usize,
    },
    Absent {
        stream_id: Id,
        retained: usize,
        queued: usize,
    },
    Reconcile {
        stream_id: Id,
        retained: usize,
        queued: usize,
        credit: credit::Detached<false>,
    },
}

fn close_connection_scoped<'d, const ID: u8, B: Recv>(
    quic: &mut scope::Access<'_, 'd, ID, B>,
    code: frame::ErrorCode,
) {
    quic.close(errors::Code::from_u16(code.wire_code()), Vec::new());
}

fn resident_token(key: Option<Key>) -> Result<Option<event::Token>, crate::conn::Error> {
    key.map(|key| {
        let raw = key.raw().get();
        event::Token::new(raw).ok_or(crate::conn::Error::Identity { raw })
    })
    .transpose()
}

fn resident_key(token: event::Token) -> Result<Key, crate::conn::Error> {
    let raw = token.raw();
    num::NonZero::<u64>::new(raw)
        .and_then(Key::from_raw)
        .ok_or(crate::conn::Error::Identity { raw })
}

fn resident_target(handle: Handle<'_>) -> crate::stream::Target {
    let local = handle.local();
    crate::stream::Target::resident(local.id(), local.key())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Writable,
    Readable {
        stream_id: Id,
    },
    Reset {
        stream_id: Id,
        error_code: errors::Code,
    },
    Stopped {
        stream_id: Id,
        error_code: errors::Code,
    },
}

impl Event {
    const fn stream_id(self) -> Option<Id> {
        match self {
            Self::Writable => None,
            Self::Readable { stream_id: id }
            | Self::Reset { stream_id: id, .. }
            | Self::Stopped { stream_id: id, .. } => Some(id),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Notification<'conn> {
    event: Event,
    key: Option<Key>,
    invariant: marker::PhantomData<fn(&'conn mut ()) -> &'conn mut ()>,
}

pub(in crate::manifold) struct BoundNote<'conn> {
    event: Event,
    owner: Owner<'conn>,
    handle: Option<Handle<'conn>>,
}

impl<'scope> BoundNote<'scope> {
    pub(in crate::manifold) fn drive<
        'd,
        P: rules::Policy,
        H: block::Initial,
        const ID: u8,
        B,
        C: Copy,
        O: life::Mode<C, Id>,
        const TRACKED: usize,
    >(
        self,
        session: &mut Session<'d, P, H>,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        life: &mut O,
        handle: C,
    ) -> Result<Option<report::Report>, Error>
    where
        B: Retain<'d>,
    {
        let Self {
            event,
            owner,
            handle: bound,
        } = self;
        let key = bound.map(|handle| handle.local().key());
        let (id, result, cause) = match event {
            Event::Writable => {
                session.h3.session.set_gate(Gate::Open)?;
                return Ok(None);
            }
            Event::Readable { stream_id: id } => {
                if let Some(handle) = bound {
                    match handle.try_attach(quic)? {
                        Attach::Added => {
                            if id.kind() == Kind::ClientBidi && H::REQUEST {
                                quic.sender().try_prepare(handle)?;
                            }
                        }
                        Attach::Present => {}
                    }
                }
                let mut net =
                    flow::Transport::new(quic, &mut session.receive_credits, owner, bound);
                if let Some(key) = key {
                    Pump::new(&mut net, &mut session.h3).token(id, key.raw().get())?;
                } else {
                    Pump::new(&mut net, &mut session.h3).event(id)?;
                }
                if id.direction() == Direction::Uni
                    && let Some(handle) = bound
                    && !Status::new(&session.h3).contains(handle.local())
                {
                    handle.try_release(quic)?;
                }
                if session.h3.control().has_encoder() {
                    return Ok(None);
                }
                let cap = session.h3.qpack.qpack_encoder.maximum();
                if cap == 0 {
                    return Ok(None);
                }
                let mut opened = session.egress().settle_as(quic, life, handle)?;
                let bound = quic.sender().open_handle(Direction::Uni)?;
                session.h3.control().open_encoder(resident_target(bound))?;
                let next = session.egress().settle_as(quic, life, handle)?;
                opened = opened.merged(next);
                session.h3.control().set_capacity(cap)?;
                return Ok(Some(opened));
            }
            Event::Reset {
                stream_id: id,
                error_code: code,
            } => (
                id,
                io::Receive::new(&mut session.h3).reset(id, resident_token(key)?, code),
                cause::Staging::Reset,
            ),
            Event::Stopped {
                stream_id: id,
                error_code: code,
            } => (
                id,
                io::Receive::new(&mut session.h3).stop(id, resident_token(key)?, code),
                cause::Staging::PeerRetired,
            ),
        };
        let charge = result.map_err(|(error, retired)| {
            owners::Projection::new(life, handle).retired(id, retired, cause);
            error
        })?;
        owners::Projection::new(life, handle).retired(id, charge, cause);
        if let Some(handle) = bound {
            handle.try_attach(quic)?;
        }
        Ok(None)
    }
}

impl<'conn> Notification<'conn> {
    pub fn resident(event: stream::BoundEvent<'conn>) -> Self {
        Self {
            event: event.event().into(),
            key: event.key(),
            invariant: marker::PhantomData,
        }
    }

    pub const fn event(self) -> Event {
        self.event
    }

    pub(in crate::manifold) fn bind<
        'd,
        P: rules::Policy,
        H: block::Initial,
        const ID: u8,
        B: Recv,
        const TRACKED: usize,
    >(
        self,
        session: &mut Session<'d, P, H>,
        quic: &mut scope::Access<'conn, 'd, ID, B, TRACKED>,
    ) -> Result<BoundNote<'conn>, Error> {
        let owner = session.bind_scope(quic)?.owner();
        let handle = match (self.key, self.event) {
            (Some(key), event) => event
                .stream_id()
                .map(|id| owner.bind(quic, Local::new(id, key)))
                .transpose()?,
            (None, event) => {
                let handle = event.stream_id().and_then(|id| quic.registry().handle(id));
                if handle.is_none() && matches!(event, Event::Readable { .. }) {
                    return Err(stream::Error::InvalidStream.into());
                }
                handle
            }
        };
        Ok(BoundNote {
            event: self.event,
            owner,
            handle,
        })
    }
}

impl<'conn> From<Item<'conn>> for Notification<'conn> {
    fn from(event: Item<'conn>) -> Self {
        let event = match event {
            Item::Writable => Event::Writable,
            Item::Readable { id } => Event::Readable { stream_id: id.id() },
            Item::Reset {
                id,
                error_code: code,
            } => Event::Reset {
                stream_id: id.id(),
                error_code: code,
            },
            Item::Stopped {
                id,
                error_code: code,
            } => Event::Stopped {
                stream_id: id.id(),
                error_code: code,
            },
        };
        Self {
            event,
            key: None,
            invariant: marker::PhantomData,
        }
    }
}

impl From<stream::Event> for Event {
    fn from(event: stream::Event) -> Self {
        match event {
            stream::Event::Writable => Self::Writable,
            stream::Event::Readable { id } => Self::Readable { stream_id: id },
            stream::Event::Reset {
                id,
                error_code: code,
            } => Self::Reset {
                stream_id: id,
                error_code: code,
            },
            stream::Event::Stopped {
                id,
                error_code: code,
            } => Self::Stopped {
                stream_id: id,
                error_code: code,
            },
        }
    }
}

#[must_use = "a scoped binding must be consumed for its origin or owner"]
struct Binding<'scope> {
    origin: Origin,
    owner: Owner<'scope>,
}

impl<'scope> Binding<'scope> {
    const fn new(origin: Origin, owner: Owner<'scope>) -> Self {
        Binding { origin, owner }
    }

    const fn origin(self) -> Origin {
        self.origin
    }

    const fn owner(self) -> Owner<'scope> {
        self.owner
    }
}

const _: () = assert!(mem::size_of::<Notification<'static>>() == 4 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Binding<'static>>() == mem::size_of::<Origin>());
const _: () = assert!(
    mem::size_of::<Session<'static>>()
        == mem::size_of::<crate::conn::Connection<'static>>() + mem::size_of::<credits::Ledger>()
);

/// A borrowed local observation; the original error keeps every typed owner.
///
/// Request failures are observed as their own [`requests::Error`], so this type
/// only names the resident binding causes that have no request-level error.
#[derive(Debug)]
pub enum Diagnostic<'a> {
    ResolveNone,
    Unbound {
        stream: u64,
        resident: num::NonZero<u64>,
    },
    Stale {
        stream: u64,
        resident: num::NonZero<u64>,
        slot: u32,
    },
    ResetForeign(&'a Foreign),
    ResetStale(&'a Stale),
    ResetStream(&'a stream::Error),
}

/// Resident phase of one HTTP/3 request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    Missing,
    Reserved,
    Incoming,
    Responding,
    Duplex,
    Active,
    Stopped,
}
