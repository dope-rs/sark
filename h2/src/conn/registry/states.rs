use crate::{
    Endpoint, conn,
    conn::{
        outputs::{self, transfer},
        registry::{
            self, Store,
            history::{History, Past},
            record::{Active, Mark},
        },
    },
    flow,
    frame::{controls, numbers},
    stream,
};
use core::num::NonZero;
use o3::{
    alloc,
    depot::{
        map::{
            self,
            keyed::{
                self,
                pool::{Owner as _, fifo::Queued},
            },
        },
        queue::links,
    },
};
use sark_core::http::field::metadata::block::{Content, Initial};

/// Zero-storage proof that PUSH_PROMISE has a valid associated request.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(crate) struct Association(());

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Begin {
    Started,
    Inactive,
}

pub(crate) struct Streams<R: Initial> {
    pub(crate) store: Store<R>,
    pub(in crate::conn) pending: Pending,
}

#[derive(Default)]
pub(in crate::conn) struct Pending {
    head: Option<NonZero<u32>>,
    count: usize,
}

impl<R: Initial> Streams<R> {
    pub(crate) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: Store::try_new(plan)?,
            pending: Pending::default(),
        })
    }

    pub(crate) fn add_send(
        &mut self,
        history: &History<R>,
        proof: stream::Nonzero,
        delta: numbers::Increment,
    ) -> Result<(), conn::Error> {
        let Some(mut held) = self.store.table.occupied(proof) else {
            return match history.classify(proof) {
                Past::Closed => Ok(()),
                Past::Idle => Err(conn::Error::Protocol(conn::Protocol::Idle(proof.get()))),
            };
        };
        let active = &mut held.get_mut().active;
        let blocked = active.send_window.is_stalled();
        if active.state == stream::State::ReservedRemote {
            return Err(conn::Error::Protocol(conn::Protocol::WindowUpdate {
                stream: proof.get(),
                state: active.state,
            }));
        }
        active
            .send_window
            .increase(delta)
            .map_err(conn::Error::Increase)?;
        if blocked && !active.send_window.is_stalled() {
            Queued::push_back(&mut held);
        }
        Ok(())
    }

    pub(crate) fn adjust_send(
        &mut self,
        delta: i32,
        active: NonZero<usize>,
    ) -> Result<(), flow::Adjust> {
        let mut left = active.get();
        for index in links::Index::positions(0..self.store.capacity() as u32) {
            let Some(mut held) = self.store.table.held(index.position()) else {
                continue;
            };
            let active = &mut held.get_mut().active;
            let blocked = active.send_window.is_stalled();
            active.send_window.adjust(delta)?;
            if blocked && !active.send_window.is_stalled() {
                Queued::push_back(&mut held);
            }
            left -= 1;
            if left == 0 {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn poll_wake(&mut self) -> Option<crate::Key> {
        Some(self.store.table.pop_front()?.get().key)
    }

    pub(crate) fn begin_reset(&mut self, key: crate::Key, error: numbers::ErrorCode) -> Begin {
        let Some(entry) = key.locate(&mut self.store) else {
            return Begin::Inactive;
        };
        entry.reset(error, &mut self.pending, false);
        Begin::Started
    }

    pub(in crate::conn) fn resets(&mut self) -> Resets<'_> {
        Resets {
            table: keyed::raw::Parked::from(&mut self.store.table),
            pending: &mut self.pending,
        }
    }

    pub(crate) fn reset_len(&self) -> usize {
        self.pending.count
    }

    pub(crate) fn association(
        &self,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Result<Association, conn::Association> {
        let id = proof.get();
        match crate::Endpoint::of::<R>() {
            Endpoint::Server => {
                return Err(conn::Association::Role {
                    stream: id,
                    endpoint: Endpoint::Server,
                });
            }
            Endpoint::Client => {}
        }
        if !History::<R>::is_local(id) {
            return Err(conn::Association::Peer(id));
        }
        let state = match self.store.find(proof) {
            Some((_, record)) if record.content == Content::Tunnel => {
                return Err(conn::Association::Tunnel(id));
            }
            Some((_, record)) => record.state,
            None => match history.classify(proof) {
                Past::Closed => stream::State::Closed,
                Past::Idle => return Err(conn::Association::Idle(id)),
            },
        };
        match state {
            stream::State::Open | stream::State::HalfClosedLocal => Ok(Association(())),
            state => Err(conn::Association::State { stream: id, state }),
        }
    }
}

const _: () = assert!(core::mem::size_of::<Association>() == 0);

pub(in crate::conn) struct Resets<'a> {
    table: keyed::raw::Parked<'a, registry::Table>,
    pending: &'a mut Pending,
}

impl Resets<'_> {
    pub(in crate::conn) fn drain(mut self, output: &mut transfer::Tail<'_>) -> outputs::Barrier {
        while let Some(slot) = self.pending.head {
            let Some((mut row, (Mark::Reset(error), next))) = self.table.get_mut(slot) else {
                unreachable!("reset")
            };
            let wire =
                controls::RstStream::from_stream(stream::Nonzero::from(row.get().key), error);
            if output.write(wire).is_err() {
                return outputs::Barrier::Blocked;
            }
            self.pending.head = next;
            self.pending.count -= 1;
            if row.get().active.is_held() {
                row.set((Mark::Held, None));
            } else {
                Queued::retire(row);
            }
        }
        outputs::Barrier::Open
    }
}

pub(in crate::conn) struct Transition<'a>(registry::Held<'a>);

impl<'a> From<registry::Held<'a>> for Transition<'a> {
    fn from(held: registry::Held<'a>) -> Self {
        Self(held)
    }
}

pub(in crate::conn) trait Locate {
    fn locate<R: Initial>(self, store: &mut Store<R>) -> Option<Transition<'_>>;
}

impl Locate for stream::Nonzero {
    fn locate<R: Initial>(self, store: &mut Store<R>) -> Option<Transition<'_>> {
        store.table.occupied(self).map(Transition)
    }
}

impl Locate for crate::Key {
    fn locate<R: Initial>(self, store: &mut Store<R>) -> Option<Transition<'_>> {
        store.held(self).map(Transition)
    }
}

impl<'a> Transition<'a> {
    pub(in crate::conn) fn find<R: Initial>(
        store: &'a mut Store<R>,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Result<Self, Past> {
        proof.locate(store).ok_or_else(|| history.classify(proof))
    }

    pub(crate) fn key(&self) -> crate::Key {
        self.0.get().key
    }

    pub(in crate::conn) fn get(&self) -> &Active {
        &self.0.get().active
    }

    pub(in crate::conn) fn active(&mut self) -> &mut Active {
        &mut self.0.get_mut().active
    }

    pub(in crate::conn) fn parts(&mut self) -> (crate::Key, &mut Active) {
        let row = self.0.get_mut();
        (row.key, &mut row.active)
    }

    fn retire(&mut self, notify: bool) -> (crate::Key, &mut Active) {
        let (row, counts) = self.0.split();
        let key = row.key;
        *counts.for_id(key.id()) -= 1;
        row.active.notify(notify);
        (key, &mut row.active)
    }

    pub(in crate::conn) fn remove(mut self, reset: bool) {
        let (_, active) = self.retire(reset);
        if active.is_held() {
            self.0.unlink((Mark::Held, None));
        } else {
            self.0.discard();
        }
    }

    pub(in crate::conn) fn reset<'r>(
        mut self,
        error: numbers::ErrorCode,
        pending: &'r mut Pending,
        notify: bool,
    ) -> (crate::Key, Resets<'r>)
    where
        'a: 'r,
    {
        let (key, _) = self.retire(notify);
        let next = pending.head.replace(self.0.slot());
        pending.count += 1;
        let table = keyed::raw::Parked::from(self.0.unlink((Mark::Reset(error), next)));
        (key, Resets { table, pending })
    }
}
