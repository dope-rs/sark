//! Fiber-free manifold integration for HTTP/3 over dope-quic.
use std::{marker, mem, num, ops::ControlFlow};

use crate::conn::io::replies::Pending;
use conn::{
    scope, stream,
    stream::resident::{Attach, Foreign, Handle, Key, Local, Origin, Owner, Stale},
};
use dope_quic::{
    conn,
    conn::stream::{Event, event::Item, recv::credit},
    errors,
    stream::{Recv, Retain},
    wire::stream::{Direction, Id, Kind},
};
use encoder::pending::Initial;
use o3::mem::slot;
use sark_core::http::{
    field::metadata::{
        block,
        section::{rules, state::decode::Head},
    },
    owner::cause,
};
use sark_core::life;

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
type Output<'s, 'd, M, S, E = crate::conn::Error> = Result<(Staged<'s, 'd, M>, S), E>;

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

#[derive(Clone, Copy)]
pub struct Notification<'conn> {
    event: Event,
    key: Option<Key>,
    invariant: marker::PhantomData<fn(&'conn mut ()) -> &'conn mut ()>,
}

fn select<'scope, 'd, const ID: u8, B: Recv, const TRACKED: usize>(
    session: &mut Session<'d, impl rules::Policy, impl block::Initial>,
    quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
    event: Event,
    key: Option<Key>,
) -> Result<(Owner<'scope>, Option<Handle<'scope>>), Error> {
    let owner = session.bind_scope(quic)?.owner();
    let bound = match event {
        Event::Writable => None,
        Event::Readable { id } | Event::Reset { id, .. } | Event::Stopped { id, .. } => match key {
            Some(key) => Some(owner.bind(quic, Local::new(id, key))?),
            None => {
                let handle = quic.registry().handle(id);
                if handle.is_none() && matches!(event, Event::Readable { .. }) {
                    return Err(stream::Error::InvalidStream.into());
                }
                handle
            }
        },
    };
    Ok((owner, bound))
}

fn ingest<
    'd,
    const PREPARE: bool,
    P: rules::Policy,
    H: block::Initial,
    C: Copy,
    const ID: u8,
    const TRACKED: usize,
>(
    net: &mut flow::Transport<'d, '_, '_, ID, impl Retain<'d>, TRACKED>,
    h3: &mut crate::conn::Connection<'d, P, rules::RejectPush, H>,
    event: Event,
    life: &mut impl life::Mode<C, Id>,
    handle: C,
    mut head: Option<&mut Option<Head<P, H>>>,
) -> Result<Option<report::Report>, Error> {
    let bound = net.receive_handle;
    let token = resident_token(bound.map(|handle| handle.local().key()))?;
    let (id, result, cause) = match event {
        Event::Writable => {
            h3.session.set_gate(Gate::Open)?;
            return Ok(None);
        }
        Event::Readable { id } => {
            if let Some(handle) = bound
                && handle.try_attach(net.scope)? == Attach::Added
                && PREPARE
                && H::REQUEST
                && id.kind() == Kind::ClientBidi
            {
                net.scope.sender().try_prepare(handle)?;
            }
            let token = token.unwrap_or_else(|| id.into());
            if let Some((credit, bytes)) =
                Pump::new(net, h3).pump(id, Some(token), head.as_deref_mut())?
            {
                let accepted = net.credits.settle(credit, net.scope);
                if matches!(accepted, Ok(ControlFlow::Continue(()))) {
                    return Ok(None);
                }
                if let Some(head) = head.and_then(Option::take) {
                    h3.events().restore(id, token, head, Some(bytes))?;
                }
                if let Err(error) = accepted {
                    return Err(error.into());
                }
                Pump::new(net, h3).credit()?;
            }
            if id.direction() == Direction::Uni
                && let Some(handle) = bound
                && !Status::new(h3).contains(handle.local())
            {
                handle.try_release(net.scope)?;
            }
            let cap = h3.qpack.qpack_encoder.maximum();
            if cap == 0 || h3.control().has_encoder() {
                return Ok(None);
            }
            let opened = net.pump::<true, _, _, _, _>(h3, life, handle)?;
            let bound = net.scope.sender().open_handle(Direction::Uni)?;
            h3.control().open_encoder(resident_target(bound))?;
            let next = net.pump::<true, _, _, _, _>(h3, life, handle)?;
            h3.control().set_capacity(cap)?;
            return Ok(Some(opened.merged(next)));
        }
        Event::Reset {
            id,
            error_code: code,
        } => (
            id,
            io::Receive::new(h3).reset(id, token, code),
            cause::Staging::Reset,
        ),
        Event::Stopped {
            id,
            error_code: code,
        } => (
            id,
            io::Receive::new(h3).stop(id, token, code),
            cause::Staging::PeerRetired,
        ),
    };
    let charge = result.map_err(|(error, retired)| {
        owners::Projection::new(life, handle).retired(id, retired, cause);
        error
    })?;
    owners::Projection::new(life, handle).retired(id, charge, cause);
    if let Some(handle) = bound {
        handle.try_attach(net.scope)?;
    }
    Ok(None)
}
impl<'conn> Notification<'conn> {
    pub fn resident(event: stream::BoundEvent<'conn>) -> Self {
        Self {
            event: event.event(),
            key: event.key(),
            invariant: marker::PhantomData,
        }
    }
}

impl<'conn> From<Item<'conn>> for Notification<'conn> {
    fn from(event: Item<'conn>) -> Self {
        let event = match event {
            Item::Writable => Event::Writable,
            Item::Readable { id } => Event::Readable { id: id.id() },
            Item::Reset {
                id,
                error_code: code,
            } => Event::Reset {
                id: id.id(),
                error_code: code,
            },
            Item::Stopped {
                id,
                error_code: code,
            } => Event::Stopped {
                id: id.id(),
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
/// Request failures are observed as their own `requests::Error`, so this type
/// only names the resident binding causes that have no request-level error.
#[derive(Debug)]
pub enum Diagnostic<'a> {
    ResolveNone,
    Unbound {
        stream: u64,
        resident: num::NonZero<u64>,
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
