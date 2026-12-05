use dope_quic::wire::stream::{Direction, Id, Kind};
use o3::buffer::storage::Shared;
use o3::{
    alloc,
    buffer::{resident, segments, storage::NonEmpty},
    depot::map::{self, flat},
};
use sark_core::manifold::stream::Boundary;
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
    stream,
};

mod critical;

use critical::{CriticalSet, Unclassified};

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
    Control(&'a mut Recv<'d>),
    Push(&'a mut Recv<'d>, &'a mut push::State),
    QpackEncoder(&'a mut Recv<'d>),
    QpackDecoder(&'a mut Recv<'d>),
    Unknown(&'a mut Recv<'d>),
}

pub(in crate::conn) enum Release {
    Missing,
    NotHeld,
    Released,
}

enum State {
    Uni,
    Request(state::State),
    Push(push::State),
    Unknown,
}

pub(in crate::conn) struct Entry<'d> {
    id: Id,
    recv: Recv<'d>,
    state: State,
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

impl Entry<'_> {
    fn is_blocked(&self) -> bool {
        self.recv.wait.is_some()
            || match &self.state {
                State::Request(state) => state.data_barrier.is_blocked(),
                State::Push(state) => state.is_waiting() || state.message.data_barrier.is_blocked(),
                State::Uni | State::Unknown => false,
            }
    }
}

pub(in crate::conn::io::ingress) struct Input<'a, 'd> {
    pub(in crate::conn::io::ingress) recv: &'a mut Recv<'d>,
    pub(in crate::conn::io::ingress) request: Option<&'a mut state::State>,
}

const _: () =
    assert!(size_of::<Entry<'static>>() == size_of::<Recv<'static>>() + 5 * size_of::<usize>());

/// A receive identity whose originating request becomes visible with its output.
pub(in crate::conn) enum Outgoing<'a, 'd> {
    Existing {
        state: &'a mut state::State,
        method: Method,
    },
    New {
        slot: map::Vacancy<&'a mut flat::Table<Entry<'d>>, u64>,
        entry: Entry<'d>,
    },
}

impl Outgoing<'_, '_> {
    pub(in crate::conn) fn commit(self) {
        match self {
            Self::Existing { state, method } => state.method = Some(method),
            Self::New { slot, entry } => {
                slot.insert(entry);
            }
        }
    }
}

pub(in crate::conn) struct Table<'d> {
    entries: flat::Table<Entry<'d>>,
    critical: CriticalSet<'d>,
    plan: map::Plan,
    limit: map::Plan,
}

impl<'d> Table<'d> {
    pub(in crate::conn) fn try_new(
        plan: map::Plan,
        limit: map::Plan,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: flat::Table::try_new(plan)?,
            critical: CriticalSet::default(),
            plan,
            limit,
        })
    }

    pub(in crate::conn::io::ingress) fn receive(
        &mut self,
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
        id: Id,
        supplied: Option<event::Token>,
    ) -> Result<Option<Input<'_, 'd>>, conn::Error> {
        let dir = direction(id)?;
        let active = self.entries.len();
        let capacity = match dir {
            Direction::Bidi => self.limit.capacity().get(),
            Direction::Uni => {
                let maximum = self.plan.capacity().get() - self.critical.len();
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
                maximum
            }
        };
        let entry = match self.entries.try_entry(id.number(), |entry| entry.id == id) {
            Some(map::Entry::Occupied(slot)) => {
                let entry = slot.into_mut();
                if entry.is_blocked() {
                    return Ok(None);
                }
                entry.recv.verify(supplied)?;
                entry
            }
            Some(map::Entry::Vacant(slot)) if active < capacity => {
                let token = supplied.unwrap_or_else(|| id.into());
                let state = match dir {
                    Direction::Bidi => State::Request(state::State::default()),
                    Direction::Uni => State::Uni,
                };
                slot.insert(Entry {
                    id,
                    recv: Recv::try_new(pool, token)?,
                    state,
                })
            }
            Some(map::Entry::Vacant(_)) | None => {
                return Err(match dir {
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
                });
            }
        };
        let request = match &mut entry.state {
            State::Request(state) => Some(state),
            State::Uni | State::Unknown | State::Push(_) => None,
        };
        Ok(Some(Input {
            recv: &mut entry.recv,
            request,
        }))
    }

    pub(in crate::conn) fn outgoing(
        &mut self,
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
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
        let limit = self.limit.capacity().get();
        match self.entries.try_entry(id.number(), |entry| entry.id == id) {
            Some(map::Entry::Occupied(entry)) => {
                let entry = entry.into_mut();
                entry.recv.verify(Some(token))?;
                let State::Request(state) = &mut entry.state else {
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
            Some(map::Entry::Vacant(slot)) if active < limit => {
                let entry = Entry {
                    id,
                    recv: Recv::try_new(pool, token)?,
                    state: State::Request(state::State::request(method)),
                };
                Ok(Some(Outgoing::New { slot, entry }))
            }
            Some(map::Entry::Vacant(_)) | None => Err(conn::Error::StreamCapacity {
                stream_id: id.get(),
                active,
                capacity: limit,
            }),
        }
    }

    pub(super) fn request_mut(&mut self, id: Id) -> Option<(&mut Recv<'d>, &mut state::State)> {
        let entry = self.entries.get_mut(id.number(), |entry| entry.id == id)?;
        match &mut entry.state {
            State::Request(state) => Some((&mut entry.recv, state)),
            State::Uni | State::Push(_) | State::Unknown => None,
        }
    }

    pub(super) fn uni_mut(&mut self, id: Id) -> Option<Uni<'_, 'd>> {
        if self.critical.contains(id) {
            return self.critical.get_mut(id);
        }
        let active = self.entries.len();
        let slot = match self.entries.try_entry(id.number(), |entry| entry.id == id) {
            Some(map::Entry::Occupied(slot)) => slot,
            Some(map::Entry::Vacant(_)) | None => return None,
        };
        if matches!(slot.get().state, State::Uni) {
            return Some(Uni::Unclassified(Unclassified {
                entry: slot,
                critical: &mut self.critical,
                active,
                limit: self.limit.capacity().get(),
            }));
        }
        let entry = slot.into_mut();
        match &mut entry.state {
            State::Push(state) => Some(Uni::Push(&mut entry.recv, state)),
            State::Unknown => Some(Uni::Unknown(&mut entry.recv)),
            State::Request(_) | State::Uni => None,
        }
    }

    pub(in crate::conn) fn recv_mut(&mut self, id: Id) -> Option<&mut Recv<'d>> {
        if let Some(recv) = self.critical.recv_mut(id) {
            return Some(recv);
        }
        self.entries
            .get_mut(id.number(), |entry| entry.id == id)
            .map(|entry| &mut entry.recv)
    }

    pub(in crate::conn) fn token(&self, id: Id) -> Option<event::Token> {
        if let Some(recv) = self.critical.recv(id) {
            return Some(recv.token);
        }
        self.entries
            .get(id.number(), |entry| entry.id == id)
            .map(|entry| entry.recv.token)
    }

    pub(in crate::conn) fn is_blocked(&self, id: Id) -> bool {
        if id.direction() == Direction::Uni
            && let Some(recv) = self.critical.recv(id)
        {
            return recv.wait.is_some();
        }
        self.entries
            .get(id.number(), |entry| entry.id == id)
            .is_some_and(Entry::is_blocked)
    }

    pub(in crate::conn) fn deliver_data(&mut self, id: Id) {
        if let Some(entry) = self.entries.get_mut(id.number(), |entry| entry.id == id)
            && let Some(state) = entry.state.message_mut()
            && state.data_barrier == Barrier::Queued
        {
            state.data_barrier = Barrier::Held;
        }
    }

    pub(super) fn reject(&mut self, id: Id) -> Result<event::Token, conn::Error> {
        let entry = self
            .entries
            .get_mut(id.number(), |entry| entry.id == id)
            .ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })?;
        let state = entry
            .state
            .message_mut()
            .ok_or(conn::Error::RequestStream {
                stream_id: id.get(),
            })?;
        state.data_barrier = Barrier::Rejected;
        Ok(entry.recv.token)
    }

    pub(in crate::conn) fn barrier(&self, id: Id) -> Barrier {
        self.entries
            .get(id.number(), |entry| entry.id == id)
            .and_then(|entry| entry.state.message())
            .map_or(Barrier::Open, |state| state.data_barrier)
    }

    pub(in crate::conn) fn release_data(&mut self, id: Id) -> Release {
        let Some(entry) = self.entries.get_mut(id.number(), |entry| entry.id == id) else {
            return Release::Missing;
        };
        if let Some(state) = entry.state.message_mut()
            && state.data_barrier.is_held()
        {
            state.data_barrier = Barrier::Open;
            Release::Released
        } else {
            Release::NotHeld
        }
    }

    pub(in crate::conn) fn clear(
        &mut self,
        id: Id,
        budget: &mut conn::ByteBudget,
        waiters: &mut wait::Table,
        retain: bool,
    ) -> Result<Option<(event::Token, usize)>, conn::Error> {
        let Some(map::Entry::Occupied(mut slot)) =
            self.entries.try_entry(id.number(), |entry| entry.id == id)
        else {
            return Ok(None);
        };
        let entry = slot.get_mut();
        let recv = &mut entry.recv;
        waiters.remove(&mut recv.wait).map_err(conn::Error::Wait)?;
        let result = (recv.token, recv.clear(budget)?);
        if retain && matches!(recv.boundary, Boundary::More) {
            let state = entry
                .state
                .message_mut()
                .ok_or(conn::Error::RequestStream {
                    stream_id: id.get(),
                })?;
            state.data_barrier = Barrier::Discarding;
        } else {
            slot.remove();
        }
        Ok(Some(result))
    }

    pub(super) fn close(&mut self, id: Id) -> Result<(), conn::Error> {
        if id.direction() == Direction::Uni && self.critical.contains(id) {
            return Err(conn::Error::ClosedCriticalStream(id.get()));
        }
        let entry = self
            .entries
            .remove(id.number(), |entry| entry.id == id)
            .ok_or(conn::Error::StreamMissing {
                stream_id: id.get(),
            })?;
        let buffered = crate::Source::len(&entry.recv.buf);
        let credit = entry.recv.credit();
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
