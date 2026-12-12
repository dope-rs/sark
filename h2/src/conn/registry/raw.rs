use crate::{
    Endpoint, conn,
    conn::{
        outputs::{self, transfer},
        registry::{
            self, Lookup, Send, Store,
            history::{History, Past},
            record::{Active, Release, ResetState, State},
        },
    },
    flow,
    frame::{controls, numbers},
    stream,
};
use core::{mem, num::NonZero, ptr};
use o3::{
    alloc,
    base::num::bounded,
    depot,
    depot::{
        index::{Initialized, Stored},
        map,
        queue::{indexed::keyed, links},
    },
};
use sark_http::field::metadata::block::{Content, Initial};

pub(crate) fn decode_key(
    stored: Stored<stream::Key>,
) -> (NonZero<u32>, bounded::raw::U32<0, { u32::MAX - 1 }>) {
    let word = stored.into_raw();
    // SAFETY: the registry issued this identity from a live wire ID and a non-sentinel slot.
    unsafe {
        (
            NonZero::new_unchecked((word >> 32) as u32),
            bounded::raw::U32::from_proven(word as u32),
        )
    }
}

pub(crate) enum Update {
    Applied,
    Past(Past),
}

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
    pub(in crate::conn) pending_reset: Option<stream::Key>,
    pub(in crate::conn) reset_count: usize,
}

impl<R: Initial> Streams<R> {
    pub(crate) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: Store::try_new(plan)?,
            pending_reset: None,
            reset_count: 0,
        })
    }

    pub(crate) fn add_send(
        &mut self,
        history: &History<R>,
        proof: stream::Nonzero,
        delta: numbers::Increment,
    ) -> Result<Update, conn::Error> {
        let Some(mut held) = self.store.table.occupied(proof) else {
            return Ok(Update::Past(history.classify(proof)));
        };
        let Some(active) = held.get_mut().state.active_mut() else {
            return Ok(Update::Past(Past::Closed));
        };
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
            Wake { held }.open();
        }
        Ok(Update::Applied)
    }

    pub(crate) fn adjust_send(&mut self, delta: i32) -> Result<(), flow::Adjust> {
        for index in links::Index::positions(0..self.store.capacity() as u32) {
            let Some(mut held) = self.store.table.held(index.position()) else {
                continue;
            };
            let Some(active) = held.get_mut().state.active_mut() else {
                continue;
            };
            let blocked = active.send_window.is_stalled();
            active.send_window.adjust(delta)?;
            if blocked && !active.send_window.is_stalled() {
                Wake { held }.open();
            }
        }
        Ok(())
    }

    pub(crate) fn poll_wake(&mut self) -> Option<stream::Key> {
        let cursor = keyed::Slot::front(Plane(self))?;
        let key = cursor.key();
        cursor.remove();
        Some(key)
    }

    pub(crate) fn remove_key(&mut self, key: stream::Key, reset: bool) {
        if let Some(row) = Transition::checked(&mut self.store, key) {
            row.remove(reset);
        }
    }

    pub(crate) fn begin_reset(&mut self, key: stream::Key, error: numbers::ErrorCode) -> Begin {
        let Some(entry) = Transition::checked(&mut self.store, key) else {
            return Begin::Inactive;
        };
        entry.reset(error, &mut self.pending_reset, &mut self.reset_count, false);
        Begin::Started
    }

    pub(in crate::conn) fn drain(&mut self, output: &mut transfer::Tail<'_>) -> outputs::Barrier {
        while let Some(key) = self.pending_reset {
            let Some(row) = self.store.table.occupied(key.id) else {
                break;
            };
            let State::Reset(reset, owner) = &row.get().state else {
                break;
            };
            let (reset, owner) = (*reset, *owner);
            let wire = controls::RstStream::from_stream(key.id, reset.error);
            if output.write(wire).is_err() {
                return outputs::Barrier::Blocked;
            }
            self.pending_reset = reset.next;
            self.reset_count -= 1;
            match owner {
                None => row.discard(),
                Some(mark) => {
                    row.unlink(mark);
                }
            }
        }
        outputs::Barrier::Open
    }

    /// # Safety
    /// This key has its first prepared duplex response and no intervening registry transition.
    pub(crate) unsafe fn hold(&mut self, key: stream::Key) {
        if let Some(mut held) = self.store.table.held(links::Index::from(key).position())
            && held.get().key == key
        {
            unsafe { ActiveState::write(&mut held.get_mut().state) }.hold();
        }
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn unhold(&mut self, key: stream::Key) {
        Release::Duplex.apply(&mut self.store.table, key);
    }

    pub(crate) fn reset_len(&self) -> usize {
        self.reset_count
    }

    pub(crate) fn association(
        &mut self,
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
        match self.store.lookup(history, proof) {
            Lookup::Active(_, record) if record.content == Content::Tunnel => {
                Err(conn::Association::Tunnel(id))
            }
            Lookup::Active(_, record) => match record.state {
                stream::State::Open | stream::State::HalfClosedLocal => Ok(Association(())),
                state => Err(conn::Association::State { stream: id, state }),
            },
            Lookup::Class(Past::Closed) => Err(conn::Association::State {
                stream: id,
                state: stream::State::Closed,
            }),
            Lookup::Class(Past::Idle) => Err(conn::Association::Idle(id)),
        }
    }
}

const _: () = assert!(core::mem::size_of::<Association>() == 0);

struct Plane<'a, R: Initial>(&'a mut Streams<R>);

struct Wake<'a> {
    held: registry::Held<'a>,
}

impl<'a> Wake<'a> {
    fn open(self) {
        if let Ok(vacant) = keyed::Slot::try_vacant(self) {
            vacant.push::<false>();
        }
    }

    fn detach(self) -> registry::Held<'a> {
        let vacant = match keyed::Slot::try_new(self) {
            Ok(member) => member.remove(),
            Err(vacant) => vacant,
        };
        vacant.release()
    }
}

// SAFETY: the detached capability retains this exact initialized slab slot.
unsafe impl<'a> depot::raw::KeyFinish<false, Send> for Wake<'a> {
    type Output = registry::Held<'a>;

    unsafe fn finish(self) -> Self::Output {
        self.held
    }
}

// SAFETY: the plane retains this exclusive registry and its paired FIFO.
unsafe impl<R: Initial> depot::raw::KeySource<Send> for Plane<'_, R> {
    type Key = stream::Key;

    fn fifo(&self) -> &keyed::Fifo<stream::Key, Send> {
        &self.0.store.table.pool().side.wakes
    }
}

unsafe impl<'a, R: Initial> depot::raw::KeyPlane<Send> for Plane<'a, R> {
    type Slot = Wake<'a>;

    fn select(live: depot::raw::Proof<(Self, links::Index), Initialized<Send>>) -> Self::Slot {
        let (Plane(root), index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<Send>>::new((
                &mut root.store.table,
                index.position(),
            ))
        };
        Wake {
            held: registry::Held::from_live(live),
        }
    }
}

// SAFETY: Wake retains this root's exclusive slot guard and its sole eligible FIFO.
unsafe impl depot::raw::KeyOwner<Send> for Wake<'_> {
    type Key = stream::Key;
    type Fifo = keyed::Fifo<stream::Key, Send>;

    fn parts(&self) -> (stream::Key, &keyed::Link<stream::Key, Send>) {
        let record = self.held.get();
        (record.key, &record.send)
    }

    fn fifo(&self) -> &keyed::Fifo<stream::Key, Send> {
        &self.held.pool().side.wakes
    }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Send>>,
    ) -> &keyed::Link<stream::Key, Send> {
        let (owner, index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<Send>>::new((&owner.held, index.position()))
        };
        &registry::Held::project(live).send
    }
}

pub(in crate::conn) struct Transition<'a> {
    wake: Wake<'a>,
}

impl<'a> Transition<'a> {
    pub(crate) fn find<R: Initial>(
        store: &'a mut Store<R>,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Result<Self, Past> {
        let Some(held) = store.table.occupied(proof) else {
            return Err(history.classify(proof));
        };
        Self::found(held)
    }

    pub(super) fn found(held: registry::Held<'a>) -> Result<Self, Past> {
        held.get().state.active().ok_or(Past::Closed)?;
        Ok(Self {
            wake: Wake { held },
        })
    }

    fn checked<R: Initial>(store: &'a mut Store<R>, key: stream::Key) -> Option<Self> {
        let held = store.table.held(links::Index::from(key).position())?;
        let record = held.get();
        if record.key != key {
            return None;
        }
        record.state.active()?;
        Some(Self {
            wake: Wake { held },
        })
    }

    /// # Safety
    /// This key remains active under the same exclusive connection loan.
    pub(in crate::conn) unsafe fn selected<R: Initial>(
        store: &'a mut Store<R>,
        key: stream::Key,
    ) -> Self {
        let held = registry::Held::from_live(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                &mut store.table,
                links::Index::from(key).position(),
            ))
        });
        Self {
            wake: Wake { held },
        }
    }

    pub(crate) fn key(&self) -> stream::Key {
        self.wake.held.get().key
    }

    pub(in crate::conn) fn get(&self) -> &Active {
        // SAFETY: selection retained the original active row exclusively.
        unsafe { &(*ptr::from_ref(&self.wake.held.get().state).cast::<ActiveState>()).value }
    }

    pub(in crate::conn) fn active(&mut self) -> &mut Active {
        // SAFETY: selection retained the original active row exclusively.
        unsafe { ActiveState::write(&mut self.wake.held.get_mut().state) }
    }

    pub(in crate::conn) fn remove(self, reset: bool) {
        let owner = self.get().retire(reset);
        let mut held = self.wake.detach();
        let (row, side) = held.split();
        *side.counts.for_id(row.key.id()) -= 1;
        match owner {
            None => held.discard(),
            Some(mark) => {
                held.unlink(mark);
            }
        }
    }

    pub(in crate::conn) fn reset(
        self,
        error: numbers::ErrorCode,
        head: &mut Option<stream::Key>,
        resets: &mut usize,
        notify: bool,
    ) {
        let owner = self.get().retire(notify);
        let mut held = self.wake.detach();
        let (row, side) = held.split();
        *side.counts.for_id(row.key.id()) -= 1;
        let record = held.detach();
        record.state = State::Reset(ResetState { error, next: *head }, owner);
        *head = Some(record.key);
        *resets += 1;
    }
}

#[repr(C)]
struct ActiveState {
    tag: u8,
    value: Active,
}

impl ActiveState {
    unsafe fn write(state: &mut State) -> &mut Active {
        unsafe { &mut (*ptr::from_mut(state).cast::<Self>()).value }
    }
}

const _: () = {
    assert!(mem::size_of::<State>() >= mem::size_of::<ActiveState>());
    assert!(mem::align_of::<State>() >= mem::align_of::<ActiveState>());
};
