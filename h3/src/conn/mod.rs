use std::{
    marker,
    mem::{align_of, size_of},
};

use dope_quic::{
    conn::stream::resident::Origin,
    wire::stream::{Direction, Id},
};
use o3::{
    buffer::{
        hold, resident, segments,
        storage::{self, inline},
    },
    depot::{array::Index, map, queue::ring},
    mem,
};
use sark_http::field::metadata::{
    block,
    section::{rules, state::Selected},
};

use self::{
    io::{
        ingress::{stream::table, wait},
        replies, write,
    },
    options::plan,
};
use crate::{
    frame,
    qpack::{decoder, decoder::state::State, encoder},
    stream,
};

mod blocked;
mod discard;
mod error;
pub mod event;
pub mod io;
pub mod options;
pub mod output;
pub mod push;
pub use discard::Discard;
pub use error::Error;

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Request,
    Response,
    RequestTrailers,
    ResponseTrailers,
    PushPromise,
}

impl Kind {
    pub(in crate::conn) fn for_phase<C: block::Initial>(phase: block::Kind) -> Self {
        match (phase, C::REQUEST) {
            (block::Kind::Initial, true) => Self::Request,
            (block::Kind::Initial, false) => Self::Response,
            (block::Kind::Trailers, true) => Self::RequestTrailers,
            (block::Kind::Trailers, false) => Self::ResponseTrailers,
            (block::Kind::PushPromise, _) => Self::PushPromise,
        }
    }
}

pub const INLINE_PREFIX_CAPACITY: usize = inline::CAPACITY;

pub struct Settings {
    pub(super) local_settings: frame::Settings,
    pub(super) peer_settings: Option<frame::Settings>,
    pub(super) max_frame_size: usize,
}

impl Settings {
    pub fn peer(&self) -> Option<&frame::Settings> {
        self.peer_settings.as_ref()
    }

    pub fn local(&self) -> &frame::Settings {
        &self.local_settings
    }
}

pub(super) struct QpackState {
    pub(super) qpack_encoder: encoder::State,
    pub(super) pending_encoder: Option<ring::Fifo<(frame::Prefix, u64)>>,
    pub(super) qpack_decoder: decoder::Decoder,
    pub(super) feedback: State,
    blocked: blocked::Blocked,
}

impl QpackState {
    pub(crate) fn published(&self) -> u64 {
        self.pending_encoder
            .as_ref()
            .and_then(ring::Fifo::front)
            .map_or_else(|| self.qpack_encoder.insert_count(), |(_, base)| *base)
    }

    pub(crate) fn is_pending(&self) -> bool {
        self.pending_encoder
            .as_ref()
            .is_some_and(|pending| !pending.is_empty())
    }
}

pub(super) struct SessionState {
    origin: Binding,
    pub(super) control: Option<stream::Target>,
    pub(super) qpack_encoder: Option<stream::Target>,
    pub(super) qpack_decoder: Option<stream::Target>,
    pub(super) goaway_id: Option<u64>,
    pub(super) sent_goaway_id: Option<u64>,
    pub(super) max_push_id: Option<u64>,
    pub(in crate::conn) pushes: push::History,
}

impl SessionState {
    fn new(plan: map::Plan, limit: usize) -> Self {
        Self {
            origin: Binding::default(),
            control: None,
            qpack_encoder: None,
            qpack_decoder: None,
            goaway_id: None,
            sent_goaway_id: None,
            max_push_id: None,
            pushes: push::History::new(plan, limit),
        }
    }

    fn check_cancel(&self, id: u64, role: event::Role) -> Result<(), Error> {
        push::check(id, self.max_push_id).map_err(Error::Push)?;
        if role == event::Role::Server && !self.pushes.contains(id) {
            return Err(Error::Push(push::Error::Unknown { push_id: id }));
        }
        Ok(())
    }
    fn is_critical(&self, id: Id) -> bool {
        [self.control, self.qpack_encoder, self.qpack_decoder]
            .into_iter()
            .flatten()
            .any(|target| target.stream_id() == id)
    }

    pub(super) fn write_gate(&self) -> write::Gate {
        self.origin.gate()
    }

    pub(super) fn set_gate(&mut self, gate: write::Gate) -> Result<(), Error> {
        self.origin.set_gate(gate)
    }
}

const _: () = {
    assert!(size_of::<SessionState>() == 22 * size_of::<u64>());
    assert!(align_of::<SessionState>() == align_of::<u64>());
};

#[derive(Clone, Copy, Default)]
enum Binding {
    #[default]
    Unbound,
    Open(Origin),
    Held(Origin),
}

impl Binding {
    const fn origin(self) -> Option<Origin> {
        match self {
            Self::Unbound => None,
            Self::Open(origin) | Self::Held(origin) => Some(origin),
        }
    }

    const fn gate(self) -> write::Gate {
        match self {
            Self::Unbound | Self::Open(_) => write::Gate::Open,
            Self::Held(_) => write::Gate::Held,
        }
    }

    fn bind(&mut self, origin: Origin) -> Result<(), Error> {
        let existing = match *self {
            Self::Unbound => {
                *self = Self::Open(origin);
                return Ok(());
            }
            Self::Open(existing) | Self::Held(existing) => existing,
        };
        Err(Error::Bound {
            existing: existing.raw(),
            attempted: origin.raw(),
        })
    }

    fn set_gate(&mut self, gate: write::Gate) -> Result<(), Error> {
        let origin = match *self {
            Self::Unbound => {
                return Err(match gate {
                    write::Gate::Open => Error::UnboundOpen,
                    write::Gate::Held => Error::UnboundHold,
                });
            }
            Self::Open(origin) | Self::Held(origin) => origin,
        };
        *self = match gate {
            write::Gate::Open => Self::Open(origin),
            write::Gate::Held => Self::Held(origin),
        };
        Ok(())
    }
}

const _: () = assert!(size_of::<Binding>() == 2 * size_of::<u64>());

pub(super) struct ByteBudget {
    retained: usize,
    limit: usize,
}

impl ByteBudget {
    pub(super) const fn new(limit: usize) -> Self {
        Self { retained: 0, limit }
    }

    pub(in crate::conn) fn try_reserve(&mut self, bytes: usize) -> Result<(), Error> {
        let retained = self
            .retained
            .checked_add(bytes)
            .filter(|retained| *retained <= self.limit)
            .ok_or(Error::ReceiveCapacity {
                retained: self.retained,
                additional: bytes,
                limit: self.limit,
            })?;
        self.retained = retained;
        Ok(())
    }

    pub(in crate::conn) fn release(&mut self, bytes: usize) -> Result<(), Error> {
        let Some(retained) = self.retained.checked_sub(bytes) else {
            return Err(Error::ReceiveRelease {
                retained: self.retained,
                released: bytes,
            });
        };
        self.retained = retained;
        Ok(())
    }
}

fn try_add_credit(total: usize, more: usize) -> Result<usize, Error> {
    total.checked_add(more).ok_or(Error::CreditOverflow {
        accumulated: total,
        additional: more,
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CreditMode {
    Open,
    Held,
}

pub(super) struct IngressState<'d, E> {
    pub(in crate::conn) waiters: wait::Table,
    pub(in crate::conn) receive_credits: ring::Fifo<(write::Credit, usize)>,
    pub(in crate::conn) events: ring::Fifo<E>,
    pub(in crate::conn) cancellations: usize,
    pub(super) budget: ByteBudget,
    pub(super) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
    pub(super) data_credit: CreditMode,
}

pub struct Connection<
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    pub(super) settings: Settings,
    pub(super) qpack: QpackState,
    pub(super) session: SessionState,
    streams: table::Table<'d>,
    pub(super) ingress:
        IngressState<'d, event::Event<'d, Selected<P>, P::Block, event::Token, Id, H>>,
    pub(super) queues: write::Queues<'d>,
    pub(super) validation: marker::PhantomData<fn() -> (P, A)>,
}

impl<'d, H: block::Initial> Connection<'d, rules::RetainRaw, rules::RejectPush, H> {
    pub fn new() -> Result<Self, options::Error> {
        Self::with_config(options::Config::default())
    }

    pub fn with_config(config: options::Config) -> Result<Self, options::Error> {
        plan::Config::new(config)?.build()
    }

    pub fn with_push<A: rules::Push>()
    -> Result<Connection<'d, rules::RetainRaw, A, H>, options::Error> {
        plan::Config::new(options::Config::default())?.build()
    }
}

impl<'d, P: rules::Policy, A: rules::Push, H: block::Initial> Connection<'d, P, A, H> {
    pub(crate) fn publish(&mut self) -> Result<(), Error> {
        let Some(front) = self
            .qpack
            .pending_encoder
            .as_mut()
            .and_then(ring::Fifo::front_entry)
        else {
            return Ok(());
        };
        let target = self.session.qpack_encoder.ok_or(Error::EncoderMissing)?;
        self.queues.enqueue(target, front)
    }

    pub fn control(&mut self) -> io::Control<'_, 'd, P, A, H> {
        io::Control::new(self)
    }

    pub fn reply(&mut self) -> replies::Reply<'_, 'd, P, A, H> {
        replies::Reply::new(self)
    }

    pub fn events(&mut self) -> io::Events<'_, 'd, P, A, H> {
        io::Events::new(self)
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    pub(crate) fn origin(&self) -> Option<Origin> {
        self.session.origin.origin()
    }

    pub(crate) fn bind(&mut self, origin: Origin) -> Result<(), Error> {
        self.session.origin.bind(origin)
    }

    pub(crate) fn admit(&self) -> Result<(), Error> {
        match self.session.goaway_id {
            Some(cutoff) => Err(Error::GoAway(cutoff)),
            None => Ok(()),
        }
    }

    pub fn wire_len(&self) -> usize {
        self.queues.write_budget.wire_len()
    }

    pub fn resident_len(&self) -> usize {
        self.queues.write_budget.resident_len()
    }

    pub fn retained(&self, id: Id) -> Result<hold::Charge, Error> {
        let mut retained = Ok(hold::Charge::default());
        for lane in [Index::at::<0>(), Index::at::<1>()] {
            for write in self.queues.writes.iter_owner(id.get(), lane) {
                if let Ok(total) = retained {
                    retained = total.try_add(write.retained());
                }
            }
        }
        retained.map_err(Error::Retention)
    }

    pub(super) fn release_rx(&mut self, bytes: usize) -> Result<(), Error> {
        self.ingress.budget.release(bytes)
    }
}

const _: () = assert!(size_of::<ByteBudget>() == 2 * size_of::<usize>());
const _: () = assert!(size_of::<Option<Origin>>() == size_of::<u64>());

fn start_uni_stream<P: rules::Policy, A: rules::Push, H: block::Initial>(
    state: &mut Connection<'_, P, A, H>,
    target: stream::Target,
    stream: frame::Stream<'_>,
) -> Result<(), Error> {
    let id = target.stream_id();
    if matches!(id.direction(), Direction::Bidi) {
        return Err(Error::StreamKind {
            stream_id: id.get(),
        });
    }
    let prefix = frame::Prefix::try_encode(&stream, frame::Wire::encoded_len(&stream))?;
    state.queues.enqueue(target, prefix)
}
