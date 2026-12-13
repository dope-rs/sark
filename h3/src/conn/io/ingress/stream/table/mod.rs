use dope_quic::wire::stream::{Direction, Id, Kind};
use o3::buffer::storage::Shared;
use o3::{
    alloc,
    buffer::{resident, segments, storage::NonEmpty},
    depot::capacity::{Count, Full},
    depot::map::{
        self,
        keyed::{Cells, Fixed, inline, ring},
    },
};
use sark_http::payload::response::Method;

use crate::{
    conn::{
        self, event,
        io::ingress::{
            receive::Recv,
            stream::{Barrier, push, state},
            wait,
        },
    },
    stream::{self, FRONT, Keyed},
};

mod critical;
mod removal;

use critical::{CriticalSet, Unclassified};
pub(in crate::conn::io::ingress) use removal::Removal;

pub(in crate::conn::io::ingress) fn direction(id: Id) -> Result<Direction, conn::Error> {
    match id.kind() {
        Kind::ClientBidi => Ok(Direction::Bidi),
        Kind::ClientUni | Kind::ServerUni => Ok(Direction::Uni),
        Kind::ServerBidi => Err(conn::Error::RequestStream {
            stream_id: id.get(),
        }),
    }
}

pub(super) enum Uni<'a, 'd> {
    Unclassified(Unclassified<'a, 'd>),
    Local(&'a mut Body<'d>),
    Control(&'a mut Recv<'d>),
    QpackEncoder(&'a mut Recv<'d>),
    QpackDecoder(&'a mut Recv<'d>),
}

impl<'d> Uni<'_, 'd> {
    pub(super) fn recv(&mut self) -> &mut Recv<'d> {
        match self {
            Self::Unclassified(stream) => stream.recv(),
            Self::Local(body) => &mut body.recv,
            Self::Control(recv) | Self::QpackEncoder(recv) | Self::QpackDecoder(recv) => recv,
        }
    }
}

pub(super) enum State {
    Uni,
    Request(state::State),
    Push(push::Push),
    Unknown,
}

type Entry<'d> = Keyed<Body<'d>>;

pub(in crate::conn) struct Body<'d> {
    pub(super) recv: Recv<'d>,
    state: State,
}

impl<'d> Body<'d> {
    pub(super) fn parts(&mut self) -> (&mut Recv<'d>, &mut State) {
        (&mut self.recv, &mut self.state)
    }
}

type Rows<'d> = Box<[Option<Entry<'d>>]>;
type Seats<'d> = Fixed<Option<Entry<'d>>, FRONT>;
type Ring<'d> = ring::Ring<Entry<'d>, Seats<'d>, Rows<'d>>;
type Pool<'d> = segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>;

fn admit<O, V>(
    id: Id,
    active: usize,
    capacity: usize,
    entry: Result<map::Entry<O, V>, Full>,
) -> Result<map::Entry<O, V>, conn::Error> {
    match entry {
        Ok(slot @ map::Entry::Occupied(_)) => Ok(slot),
        Ok(slot @ map::Entry::Vacant(_)) if active < capacity => Ok(slot),
        Ok(map::Entry::Vacant(_)) | Err(Full) => Err(match id.direction() {
            Direction::Bidi => conn::Error::StreamCapacity {
                stream_id: id.get(),
                active,
                capacity,
            },
            Direction::Uni => conn::Error::StreamAdmission {
                stream_id: id.get(),
                active,
                capacity,
            },
        }),
    }
}

impl State {
    fn message(&self) -> Option<&state::State> {
        match self {
            Self::Request(state) => Some(state),
            Self::Push(state) => Some(&state.message),
            Self::Uni | Self::Unknown => None,
        }
    }

    fn message_mut(&mut self) -> Option<&mut state::State> {
        match self {
            Self::Request(state) => Some(state),
            Self::Push(state) => Some(&mut state.message),
            Self::Uni | Self::Unknown => None,
        }
    }
}

impl<'d> Entry<'d> {
    pub(super) fn input(&mut self) -> Input<'_, 'd> {
        let request = match &mut self.body.state {
            State::Request(state) => Some(state),
            State::Uni | State::Unknown | State::Push(_) => None,
        };
        Input {
            recv: &mut self.body.recv,
            request,
        }
    }

    pub(super) fn release_data(&mut self) -> Result<(), conn::Error> {
        if let Some(state) = self.body.state.message_mut()
            && state.data_barrier.is_held()
        {
            state.data_barrier = Barrier::Open;
            return Ok(());
        }
        Err(conn::Error::CreditOpen {
            stream_id: self.id.get(),
        })
    }

    pub(in crate::conn::io::ingress) fn defer(
        &mut self,
        waiters: &mut wait::Table,
    ) -> Result<(), conn::Error> {
        if let State::Push(push) = &self.body.state
            && push.is_pending()
        {
            return Err(conn::Error::DeferBlocked {
                stream_id: self.id.get(),
            });
        }
        waiters
            .push_ready(self.id, &mut self.body.recv)
            .map_err(conn::Error::Wait)
    }

    fn is_blocked(&self) -> bool {
        self.body.recv.wait.is_some()
            || match &self.body.state {
                State::Request(state) => state.data_barrier.is_blocked(),
                State::Push(state) => state.is_blocked(),
                State::Uni | State::Unknown => false,
            }
    }
}

pub(in crate::conn::io::ingress) struct Input<'a, 'd> {
    pub(in crate::conn::io::ingress) recv: &'a mut Recv<'d>,
    pub(in crate::conn::io::ingress) request: Option<&'a mut state::State>,
}

const _: () =
    assert!(size_of::<Entry<'static>>() == size_of::<Recv<'static>>() + 7 * size_of::<usize>());

/// A receive identity whose originating request becomes visible with its output.
pub(in crate::conn) enum Outgoing<'a, 'd> {
    Existing {
        state: &'a mut state::State,
        method: Method,
    },
    New {
        slot: inline::Vacant<'a, Entry<'d>, Id, ring::Count<'a>>,
        body: Body<'d>,
    },
}

impl Outgoing<'_, '_> {
    pub(in crate::conn) fn commit(self) {
        match self {
            Self::Existing { state, method } => state.method = Some(method),
            Self::New { slot, body } => {
                slot.insert(body);
            }
        }
    }
}

pub(in crate::conn) struct Table<'d> {
    entries: Ring<'d>,
    critical: CriticalSet<'d>,
    limit: Count,
}

impl<'d> Table<'d> {
    pub(in crate::conn) fn try_new(plan: map::Plan, limit: Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: ring::Ring::new(Cells::try_fixed()?, inline::Table::try_new(plan)?),
            critical: CriticalSet::default(),
            limit,
        })
    }

    fn uni_capacity(&self) -> usize {
        self.entries.rest().limit() - self.critical.len()
    }

    pub(in crate::conn::io::ingress) fn receive(
        &mut self,
        pool: &Pool<'d>,
        id: Id,
        supplied: Option<event::Token>,
    ) -> Result<Option<Input<'_, 'd>>, conn::Error> {
        let active = self.entries.len();
        let entry = match direction(id)? {
            Direction::Bidi => {
                let capacity = self.limit.get();
                match admit(id, active, capacity, self.entries.entry(id))? {
                    map::Entry::Occupied(slot) => slot.detach(),
                    map::Entry::Vacant(slot) => {
                        let recv = Recv::try_new(pool, supplied.unwrap_or_else(|| id.into()))?;
                        let state = State::Request(state::State::default());
                        return Ok(Some(slot.insert(Body { recv, state }).detach().input()));
                    }
                }
            }
            Direction::Uni => {
                let capacity = self.uni_capacity();
                if let Some(recv) = self.critical.recv_mut(id) {
                    if recv.wait.is_some() {
                        return Ok(None);
                    }
                    recv.verify(supplied)?;
                    return Ok(Some(Input {
                        recv,
                        request: None,
                    }));
                }
                match admit(id, active, capacity, self.entries.rest_mut().entry(id))? {
                    map::Entry::Occupied(slot) => slot.detach(),
                    map::Entry::Vacant(slot) => {
                        let recv = Recv::try_new(pool, supplied.unwrap_or_else(|| id.into()))?;
                        let state = State::Uni;
                        return Ok(Some(slot.insert(Body { recv, state }).detach().input()));
                    }
                }
            }
        };
        if entry.is_blocked() {
            return Ok(None);
        }
        entry.body.recv.verify(supplied)?;
        Ok(Some(entry.input()))
    }

    pub(in crate::conn) fn outgoing(
        &mut self,
        pool: &Pool<'d>,
        target: stream::Target,
        method: Option<Method>,
    ) -> Result<Option<Outgoing<'_, 'd>>, conn::Error> {
        let Some(method) = method else {
            return Ok(None);
        };
        let id = target.stream_id();
        if id.kind() != Kind::ClientBidi {
            return Err(conn::Error::RequestStream {
                stream_id: id.get(),
            });
        }
        let token = match target.key() {
            Some(key) => event::Token::new(key.raw().get()).ok_or(conn::Error::Identity {
                raw: key.raw().get(),
            })?,
            None => id.into(),
        };
        let active = self.entries.len();
        let limit = self.limit.get();
        match admit(id, active, limit, self.entries.entry(id))? {
            map::Entry::Occupied(entry) => {
                let entry = entry.detach();
                entry.body.recv.verify(Some(token))?;
                let State::Request(state) = &mut entry.body.state else {
                    return Err(conn::Error::RequestStream {
                        stream_id: id.get(),
                    });
                };
                if state.method.is_some() {
                    return Err(conn::Error::Malformed {
                        stream_id: id.get(),
                        kind: conn::Kind::Request,
                    });
                }
                Ok(Some(Outgoing::Existing { state, method }))
            }
            map::Entry::Vacant(slot) => {
                let body = Body {
                    recv: Recv::try_new(pool, token)?,
                    state: State::Request(state::State::request(method)),
                };
                Ok(Some(Outgoing::New { slot, body }))
            }
        }
    }

    pub(super) fn entry_mut(&mut self, id: Id) -> Option<&mut Entry<'d>> {
        self.entries.get_mut(id)
    }

    pub(super) fn uni_mut(&mut self, id: Id) -> Option<Uni<'_, 'd>> {
        self.critical
            .select(id, &mut self.entries, self.limit.get())
    }

    pub(in crate::conn) fn recv_mut(&mut self, id: Id) -> Option<&mut Recv<'d>> {
        if id.direction() == Direction::Uni
            && let Some(recv) = self.critical.recv_mut(id)
        {
            return Some(recv);
        }
        self.entries.get_mut(id).map(|entry| &mut entry.body.recv)
    }

    pub(in crate::conn) fn token(&self, id: Id) -> Option<event::Token> {
        if id.direction() == Direction::Uni
            && let Some(recv) = self.critical.recv(id)
        {
            return Some(recv.token);
        }
        self.entries.get(id).map(|entry| entry.body.recv.token)
    }

    pub(in crate::conn) fn blockage(&self, id: Id) -> Option<bool> {
        if id.direction() == Direction::Uni
            && let Some(recv) = self.critical.recv(id)
        {
            return Some(recv.wait.is_some());
        }
        self.entries.get(id).map(Entry::is_blocked)
    }

    pub(in crate::conn) fn deliver_data(&mut self, id: Id) {
        if let Some(entry) = self.entries.get_mut(id)
            && let Some(state) = entry.body.state.message_mut()
            && state.data_barrier == Barrier::Queued
        {
            state.data_barrier = Barrier::Held;
        }
    }

    pub(super) fn reject(&mut self, id: Id) -> Result<event::Token, conn::Error> {
        let entry = self.entries.get_mut(id).ok_or(conn::Error::StreamMissing {
            stream_id: id.get(),
        })?;
        let state = entry
            .body
            .state
            .message_mut()
            .ok_or(conn::Error::RequestStream {
                stream_id: id.get(),
            })?;
        state.data_barrier = Barrier::Rejected;
        Ok(entry.body.recv.token)
    }

    pub(in crate::conn) fn barrier(&self, id: Id) -> Barrier {
        self.entries
            .get(id)
            .and_then(|entry| entry.body.state.message())
            .map_or(Barrier::Open, |state| state.data_barrier)
    }

    pub(super) fn close(&mut self, id: Id) -> Result<(), conn::Error> {
        if id.direction() == Direction::Uni && self.critical.contains(id) {
            return Err(conn::Error::ClosedCriticalStream(id.get()));
        }
        let entry = self.entries.remove(id).ok_or(conn::Error::StreamMissing {
            stream_id: id.get(),
        })?;
        let buffered = crate::Source::len(&entry.body.recv.buf);
        let credit = entry.body.recv.credit();
        if buffered != 0 || credit == conn::CreditMode::Held {
            return Err(conn::Error::StreamResidual {
                stream_id: id.get(),
                buffered,
                held: credit,
            });
        }
        Ok(())
    }

    pub(in crate::conn) fn is_critical(&self, id: Id) -> bool {
        self.critical.contains(id)
    }

    pub(in crate::conn) fn is_encoder(&self, id: Id) -> bool {
        self.critical.is_encoder(id)
    }
}
