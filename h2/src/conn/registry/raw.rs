use crate::{
    Endpoint, conn,
    conn::{
        outputs,
        registry::{
            Counts, Lookup, Send, Store,
            history::{History, Past},
            record::{Active, Release, ResetState, Row, State},
        },
    },
    flow,
    frame::numbers,
    stream,
};
use core::{mem, num::NonZero, ptr};
use sark_http::field::metadata::block::Content;
use o3::{
    alloc, base::num::bounded, depot,
    depot::{
        arena::slab,
        index::{Initialized, Stored},
        map::{self, flat},
        queue::{indexed::keyed, links},
    },
};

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
pub(crate) struct Association;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Begin {
    Started,
    Inactive,
}

pub(crate) struct Streams<R: crate::Role> {
    pub(crate) store: Store<R>,
    pub(in crate::conn) send_wakes: keyed::Fifo<stream::Key, Send>,
    pub(in crate::conn) pending_reset: Option<stream::Key>,
    pub(in crate::conn) reset_count: usize,
}

impl<R: crate::Role> Streams<R> {
    pub(crate) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: Store::try_new(plan)?,
            send_wakes: keyed::Fifo::new(),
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
        let Some(key) = self.store.key(proof) else {
            return Ok(Update::Past(history.classify(proof)));
        };
        let mut entry = slab::raw::Occupied::try_at(&mut self.store.streams, key.slot.get())
            .map_err(|cause| conn::Error::WakeSlot { key, cause })?;
        let actual = entry.get().key;
        if actual != key {
            return Err(conn::Error::WakeIdentity {
                expected: key,
                actual,
            });
        }
        let Some(active) = entry.get_mut().state.active_mut() else {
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
            Wake {
                entry,
                fifo: &mut self.send_wakes,
            }
            .open();
        }
        Ok(Update::Applied)
    }

    pub(crate) fn adjust_send(&mut self, delta: i32) -> Result<(), flow::Adjust> {
        for index in 0..self.store.capacity() {
            let Some(mut entry) = slab::raw::Occupied::at(&mut self.store.streams, index as u32)
            else {
                continue;
            };
            let Some(active) = entry.get_mut().state.active_mut() else {
                continue;
            };
            let blocked = active.send_window.is_stalled();
            active.send_window.adjust(delta)?;
            if blocked && !active.send_window.is_stalled() {
                Wake {
                    entry,
                    fifo: &mut self.send_wakes,
                }
                .open();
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
        let Some(entry) = Transition::checked(&mut self.store, &mut self.send_wakes, key) else {
            return;
        };
        if let Some(index) = entry
            .index
            .occupied(u64::from(key.id().into_u32()), |item| *item == key)
        {
            Transition {
                index,
                wake: entry.wake,
                count: entry.count,
            }
            .remove(reset);
        }
    }

    pub(crate) fn begin_reset(&mut self, key: stream::Key, error: numbers::ErrorCode) -> Begin {
        let Some(entry) = Transition::checked(&mut self.store, &mut self.send_wakes, key) else {
            return Begin::Inactive;
        };
        entry.reset(error, &mut self.pending_reset, &mut self.reset_count, false);
        Begin::Started
    }

    pub(in crate::conn) fn drain<T: outputs::Reset + ?Sized>(
        &mut self,
        output: &mut T,
    ) -> outputs::Barrier {
        while let Some(key) = self.pending_reset {
            let Some(index) = self
                .store
                .by_id
                .occupied(u64::from(key.id().into_u32()), |item| *item == key)
            else {
                break;
            };
            let Some(slot) = slab::raw::Occupied::at(&mut self.store.streams, key.slot.get()) else {
                break;
            };
            let State::Reset(reset, owner) = &slot.get().state else {
                break;
            };
            if output.write(slot.get().key, reset.error).is_err() {
                return outputs::Barrier::Blocked;
            }
            self.pending_reset = reset.next;
            self.reset_count -= 1;
            let owner = *owner;
            index.remove();
            owner.finish(slot);
        }
        outputs::Barrier::Open
    }

    /// # Safety
    /// This key has its first prepared duplex response and no intervening registry transition.
    pub(crate) unsafe fn hold(&mut self, key: stream::Key) {
        if let Some(mut slot) = Row::occupied(&mut self.store.streams, key) {
            unsafe { ActiveState::write(&mut slot.get_mut().state) }.hold();
        }
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn unhold(&mut self, key: stream::Key) {
        if let Some(slot) = Row::occupied(&mut self.store.streams, key) {
            Release::Duplex.apply(slot);
        }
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
                stream::State::Open | stream::State::HalfClosedLocal => Ok(Association),
                state => Err(conn::Association::State { stream: id, state }),
            },
            Lookup::Class(Past::Closed) => Ok(Association),
            Lookup::Class(Past::Idle) => Err(conn::Association::Idle(id)),
        }
    }
}

const _: () = assert!(core::mem::size_of::<Association>() == 0);

struct Plane<'a, R: crate::Role>(&'a mut Streams<R>);

struct Wake<'a> {
    entry: slab::raw::Occupied<'a, Row>,
    fifo: &'a mut keyed::Fifo<stream::Key, Send>,
}

impl<'a> Wake<'a> {
    fn open(self) {
        if let Ok(vacant) = keyed::Slot::try_vacant(self) {
            vacant.push::<false>();
        }
    }

    fn detach(self) -> slab::raw::Occupied<'a, Row> {
        let vacant = match keyed::Slot::try_new(self) {
            Ok(member) => member.remove(),
            Err(vacant) => vacant,
        };
        vacant.release()
    }
}

// SAFETY: the detached capability retains this exact initialized slab slot.
unsafe impl<'a> depot::raw::KeyFinish<false, Send> for Wake<'a> {
    type Output = slab::raw::Occupied<'a, Row>;

    unsafe fn finish(self) -> Self::Output {
        self.entry
    }
}

// SAFETY: the plane retains this exclusive registry and its paired FIFO.
unsafe impl<R: crate::Role> depot::raw::KeySource<Send> for Plane<'_, R> {
    type Key = stream::Key;

    fn fifo(&self) -> &keyed::Fifo<stream::Key, Send> {
        &self.0.send_wakes
    }
}

unsafe impl<'a, R: crate::Role> depot::raw::KeyPlane<Send> for Plane<'a, R> {
    type Slot = Wake<'a>;

    fn select(live: depot::raw::Proof<(Self, links::Index), Initialized<Send>>) -> Self::Slot {
        let (Plane(root), index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<Send>>::new((&mut root.store.streams, index))
        };
        let entry = slab::raw::Occupied::from_live(live);
        Wake {
            entry,
            fifo: &mut root.send_wakes,
        }
    }
}

// SAFETY: Wake retains this root's exclusive slot guard and its sole eligible FIFO.
unsafe impl depot::raw::KeyOwner<Send> for Wake<'_> {
    type Key = stream::Key;
    type Fifo = keyed::Fifo<stream::Key, Send>;

    fn parts(&self) -> (stream::Key, &keyed::Link<stream::Key, Send>) {
        let record = self.entry.get();
        (record.key, &record.send)
    }

    fn fifo(&self) -> &keyed::Fifo<stream::Key, Send> {
        self.fifo
    }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Send>>,
    ) -> &keyed::Link<stream::Key, Send> {
        let (owner, index) = live.into_inner();
        let live = unsafe { depot::raw::Proof::<_, Initialized<Send>>::new((&owner.entry, index)) };
        &slab::raw::Occupied::project(live).send
    }
}

pub(in crate::conn) struct Transition<'a, I = map::Found<&'a mut flat::Table<stream::Key>>> {
    index: I,
    wake: Wake<'a>,
    count: &'a mut usize,
}

pub(in crate::conn) trait Remove {
    type Output;
    fn remove(self, key: stream::Key) -> Self::Output;
}

impl Remove for map::Found<&mut flat::Table<stream::Key>> {
    type Output = ();
    fn remove(self, _: stream::Key) {
        self.remove();
    }
}

impl Remove for &mut flat::Table<stream::Key> {
    type Output = Result<(), conn::Error>;
    fn remove(self, key: stream::Key) -> Self::Output {
        self.occupied(u64::from(key.id().into_u32()), |entry| *entry == key)
            .ok_or(conn::Error::InactiveStream(key))?
            .remove();
        Ok(())
    }
}

impl<'a> Transition<'a> {
    pub(crate) fn find<R: crate::Role>(
        store: &'a mut Store<R>,
        wakes: &'a mut keyed::Fifo<stream::Key, Send>,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Result<Self, Past> {
        let id = proof.get();
        let Some(index) = store
            .by_id
            .occupied(u64::from(id.into_u32()), |key| key.id() == id)
        else {
            return Err(history.classify(proof));
        };
        Self::found(index, &mut store.streams, &mut store.counts, wakes, history)
    }

    pub(super) fn found<R: crate::Role>(
        index: map::Found<&'a mut flat::Table<stream::Key>>,
        streams: &'a mut slab::Store<Row>,
        counts: &'a mut Counts<R>,
        fifo: &'a mut keyed::Fifo<stream::Key, Send>,
        history: &History<R>,
    ) -> Result<Self, Past> {
        let key = *index.get();
        let Some(entry) = slab::raw::Occupied::at(streams, key.slot.get()) else {
            return Err(history.classify(key.id));
        };
        entry.get().state.active().ok_or(Past::Closed)?;
        Ok(Self {
            index,
            wake: Wake { entry, fifo },
            count: counts.for_id(key.id()),
        })
    }
}

impl<'a> Transition<'a, &'a mut flat::Table<stream::Key>> {
    fn checked<R: crate::Role>(
        store: &'a mut Store<R>,
        fifo: &'a mut keyed::Fifo<stream::Key, Send>,
        key: stream::Key,
    ) -> Option<Self> {
        let entry = Row::occupied(&mut store.streams, key)?;
        entry.get().state.active()?;
        Some(Self {
            index: &mut store.by_id,
            wake: Wake { entry, fifo },
            count: store.counts.for_id(key.id()),
        })
    }

    /// # Safety
    /// This key remains active under the same exclusive connection loan.
    pub(in crate::conn) unsafe fn selected<R: crate::Role>(
        store: &'a mut Store<R>,
        fifo: &'a mut keyed::Fifo<stream::Key, Send>,
        key: stream::Key,
    ) -> Self {
        let entry = slab::raw::Occupied::from_live(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                &mut store.streams,
                links::Index::from(key),
            ))
        });
        Self {
            index: &mut store.by_id,
            wake: Wake { entry, fifo },
            count: store.counts.for_id(key.id()),
        }
    }
}

impl<'a, I: Remove> Transition<'a, I> {
    pub(crate) fn key(&self) -> stream::Key {
        self.wake.entry.get().key
    }

    pub(in crate::conn) fn get(&self) -> &Active {
        // SAFETY: selection retained the original active row exclusively.
        unsafe { &(*ptr::from_ref(&self.wake.entry.get().state).cast::<ActiveState>()).value }
    }

    pub(in crate::conn) fn active(&mut self) -> &mut Active {
        // SAFETY: selection retained the original active row exclusively.
        unsafe { ActiveState::write(&mut self.wake.entry.get_mut().state) }
    }

    pub(in crate::conn) fn into_active(self) -> &'a mut Active {
        // SAFETY: consuming the occupied slot keeps its original exclusive active-row loan.
        unsafe { ActiveState::write(&mut self.wake.entry.into_mut().state) }
    }

    pub(in crate::conn) fn remove(self, reset: bool) -> I::Output {
        let owner = self.get().retire(reset);
        let slot = self.wake.detach();
        let result = self.index.remove(slot.get().key);
        owner.finish(slot);
        *self.count -= 1;
        result
    }

    pub(in crate::conn) fn reset(
        self,
        error: numbers::ErrorCode,
        head: &mut Option<stream::Key>,
        resets: &mut usize,
        notify: bool,
    ) {
        let owner = self.get().retire(notify);
        let mut slot = self.wake.detach();
        let key = slot.get().key;
        slot.get_mut().state = State::Reset(ResetState { error, next: *head }, owner);
        *self.count -= 1;
        *head = Some(key);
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
