use core::{marker, mem, ops::ControlFlow, ptr};

use o3::{
    alloc, depot,
    depot::{
        arena::slab,
        index::Initialized,
        map::{self, flat},
        queue::{indexed::keyed, links},
    },
};
use sark_core::manifold::stream::Section;
use sark_http::payload::response::Method;

use crate::{
    Endpoint, conn,
    conn::registry::history::{History, Past, Peer},
    flow,
    frame::numbers,
    stream,
};

pub(crate) enum Update {
    Applied,
    Past(Past),
}

/// Zero-storage proof that PUSH_PROMISE has a valid associated request.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(crate) struct Association;

pub struct Active {
    pub(crate) state: stream::State,
    pub(crate) method: Option<Method>,
    pub(crate) content: stream::Content,
    peer: Live,
    pub(crate) send_window: flow::Window,
    pub(crate) recv_window: u32,
    pub(crate) remaining: u64,
}

impl Active {
    pub fn state(&self) -> stream::State {
        self.state
    }

    pub fn send_window(&self) -> flow::Window {
        self.send_window
    }

    pub fn recv_window(&self) -> flow::Window {
        flow::Window::with(self.recv_window as i32)
    }

    pub(crate) fn section(&self) -> Section {
        match self.peer {
            Live::Initial => Section::Initial,
            _ => Section::Trailing,
        }
    }

    pub(crate) fn finish_head(&mut self) {
        if matches!(self.peer, Live::Initial) {
            self.peer = Live::Trailing;
        }
    }

    /// # Safety
    /// The same record has accepted its first END after initial-head completion.
    pub(crate) unsafe fn queue_end(&mut self) {
        let ending = unsafe { &*ptr::from_mut(&mut self.peer).cast::<Ending>() };
        self.peer = match ending {
            Ending::Trailing => Live::End,
            Ending::Duplex => Live::DuplexEnd,
        };
    }

    unsafe fn hold(&mut self) {
        let holding = unsafe { &*ptr::from_mut(&mut self.peer).cast::<Holding>() };
        self.peer = match holding {
            Holding::Trailing => Live::Duplex,
            Holding::End => Live::DuplexEnd,
        };
    }

    unsafe fn release(&mut self) {
        let duplex = unsafe { &*ptr::from_mut(&mut self.peer).cast::<DuplexLive>() };
        self.peer = match duplex {
            DuplexLive::Duplex => Live::Trailing,
            DuplexLive::End => Live::End,
        };
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Begin {
    Started,
    Inactive,
}

pub(crate) struct Pending<'a> {
    head: &'a mut Option<stream::Key>,
    count: &'a mut usize,
    index: map::Found<&'a mut flat::Table<stream::Key>>,
    slot: slab::raw::Occupied<'a, Record>,
    error: numbers::ErrorCode,
    next: Option<stream::Key>,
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
        let id = proof.get();
        let Some(key) = self
            .store
            .by_id
            .get(u64::from(id.into_u32()), |key| key.id() == id)
            .copied()
        else {
            return Ok(Update::Past(history.classify(proof)));
        };
        let mut entry = slab::raw::Occupied::try_at(&mut self.store.streams, key.slot())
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
        let Self {
            store,
            send_wakes: wakes,
            ..
        } = self;
        if let Some(entry) = Transition::try_new(store, wakes, key) {
            entry.remove(reset);
        }
    }

    pub(crate) fn begin_reset(&mut self, key: stream::Key, error: numbers::ErrorCode) -> Begin {
        let Self {
            store,
            send_wakes: wakes,
            pending_reset: head,
            reset_count: count,
        } = self;
        let Some(entry) = Transition::try_new(store, wakes, key) else {
            return Begin::Inactive;
        };
        entry.reset(error, head, count, false);
        Begin::Started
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
            Lookup::Active(_, record) if record.content == stream::Content::Tunnel => {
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

impl<'a> Pending<'a> {
    pub(crate) fn new<R: crate::Role>(owner: &'a mut Streams<R>) -> Option<Self> {
        let Streams {
            store: Store { by_id, streams, .. },
            pending_reset: head,
            reset_count: count,
            ..
        } = owner;
        let key = (*head)?;
        let index = by_id.occupied(u64::from(key.id().into_u32()), |entry| *entry == key)?;
        let slot = slab::raw::Occupied::at(streams, key.slot())?;
        let ResetState { error, next } = slot.get().state.reset()?;
        Some(Self {
            head,
            count,
            index,
            slot,
            error,
            next,
        })
    }

    pub(crate) fn key(&self) -> stream::Key {
        self.slot.get().key
    }

    pub(crate) const fn error(&self) -> numbers::ErrorCode {
        self.error
    }

    pub(crate) fn commit(self) {
        *self.head = self.next;
        *self.count -= 1;
        let owner = unsafe { self.slot.get().state.reset_owner() };
        owner.finish(self.index, self.slot);
    }
}

const _: () = assert!(core::mem::size_of::<Association>() == 0);

struct Plane<'a, R: crate::Role>(&'a mut Streams<R>);

struct Wake<'a> {
    entry: slab::raw::Occupied<'a, Record>,
    fifo: &'a mut keyed::Fifo<stream::Key, Send>,
}

impl<'a> Wake<'a> {
    fn open(self) {
        if let Ok(vacant) = keyed::Slot::try_vacant(self) {
            vacant.push::<false>();
        }
    }

    fn clear(
        entry: slab::raw::Occupied<'a, Record>,
        fifo: &'a mut keyed::Fifo<stream::Key, Send>,
    ) -> keyed::Slot<Self, Send, false> {
        match keyed::Slot::try_new(Self { entry, fifo }) {
            Ok(member) => member.remove(),
            Err(vacant) => vacant,
        }
    }
}

// SAFETY: the detached capability retains this exact initialized slab slot.
unsafe impl<'a> depot::raw::KeyFinish<false, Send> for Wake<'a> {
    type Output = slab::raw::Occupied<'a, Record>;

    unsafe fn finish(self) -> Self::Output {
        self.entry
    }
}

// SAFETY: the plane retains the original exclusive Streams and its permanently paired FIFO.
unsafe impl<R: crate::Role> depot::raw::KeySource<Send> for Plane<'_, R> {
    type Key = stream::Key;

    fn fifo(&self) -> &keyed::Fifo<stream::Key, Send> {
        &self.0.send_wakes
    }
}

unsafe impl<'a, R: crate::Role> depot::raw::KeyPlane<Send> for Plane<'a, R> {
    type Slot = Wake<'a>;

    fn select(live: depot::raw::Proof<(Self, links::Index), Initialized<Send>>) -> Self::Slot {
        let (owner, index) = live.into_inner();
        let root = owner.0;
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

#[repr(u8)]
enum State {
    Active(Active),
    Reset(ResetState, Closed),
    Closed(Closed),
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Live {
    Initial,
    Trailing,
    Duplex,
    End,
    DuplexEnd,
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Closed {
    None,
    Duplex,
    End,
    DuplexEnd,
    Reset,
    DuplexReset,
}

#[derive(Clone, Copy)]
struct ResetState {
    error: numbers::ErrorCode,
    next: Option<stream::Key>,
}

#[derive(Clone, Copy)]
pub(crate) enum Notice {
    End,
    Reset,
    Cancel,
}

impl Live {
    fn retire(self, reset: bool) -> Closed {
        match (self, reset) {
            (Self::Initial | Self::Trailing, false) => Closed::None,
            (Self::Duplex, false) => Closed::Duplex,
            (Self::End, false) => Closed::End,
            (Self::DuplexEnd, false) => Closed::DuplexEnd,
            (Self::Initial | Self::Trailing | Self::End, true) => Closed::Reset,
            (Self::Duplex | Self::DuplexEnd, true) => Closed::DuplexReset,
        }
    }
}

impl Closed {
    fn release(&mut self, notice: Notice) -> ControlFlow<()> {
        *self = match (*self, notice) {
            (Self::End, Notice::End | Notice::Cancel)
            | (Self::Reset, Notice::Reset | Notice::Cancel) => return ControlFlow::Break(()),
            (Self::DuplexEnd, Notice::End | Notice::Cancel)
            | (Self::DuplexReset, Notice::Reset | Notice::Cancel) => Self::Duplex,
            (phase, _) => phase,
        };
        ControlFlow::Continue(())
    }

    unsafe fn unhold(&mut self) -> ControlFlow<()> {
        let duplex = unsafe { &*ptr::from_mut(self).cast::<DuplexClosed>() };
        *self = match duplex {
            DuplexClosed::Duplex => return ControlFlow::Break(()),
            DuplexClosed::End => Self::End,
            DuplexClosed::Reset => Self::Reset,
        };
        ControlFlow::Continue(())
    }

    fn finish<I: Remove>(self, index: I, mut slot: slab::raw::Occupied<'_, Record>) -> I::Output {
        let result = index.remove(slot.get().key);
        match self {
            Closed::None => slot.discard(),
            owner => slot.get_mut().state = State::Closed(owner),
        }
        result
    }
}

impl State {
    unsafe fn read(&self) -> &Active {
        unsafe { &(*ptr::from_ref(self).cast::<ActiveState>()).value }
    }

    unsafe fn write(&mut self) -> &mut Active {
        unsafe { &mut (*ptr::from_mut(self).cast::<ActiveState>()).value }
    }

    unsafe fn reset_owner(&self) -> Closed {
        unsafe { ptr::addr_of!((*ptr::from_ref(self).cast::<ResetRecord>()).owner).read() }
    }

    fn active(&self) -> Option<&Active> {
        match self {
            Self::Active(active) => Some(active),
            _ => None,
        }
    }

    fn active_mut(&mut self) -> Option<&mut Active> {
        match self {
            Self::Active(active) => Some(active),
            _ => None,
        }
    }

    fn reset(&self) -> Option<ResetState> {
        match self {
            Self::Reset(reset, _) => Some(*reset),
            _ => None,
        }
    }

    fn release(&mut self, notice: Notice) -> ControlFlow<()> {
        match self {
            Self::Active(active) => {
                active.peer = match (active.peer, notice) {
                    (Live::End, Notice::End | Notice::Cancel) => Live::Trailing,
                    (Live::DuplexEnd, Notice::End | Notice::Cancel) => Live::Duplex,
                    (phase, _) => phase,
                };
            }
            Self::Reset(_, owner) => {
                if owner.release(notice).is_break() {
                    *owner = Closed::None;
                }
            }
            Self::Closed(owner) => return owner.release(notice),
        }
        ControlFlow::Continue(())
    }
}

struct Record {
    key: stream::Key,
    send: keyed::Link<stream::Key, Send>,
    state: State,
}

pub(in crate::conn) enum Send {}

pub(crate) enum Lookup<'a> {
    Active(stream::Key, &'a mut Active),
    Class(Past),
}

pub(in crate::conn) enum Admission<'s, 'h, R: crate::Role> {
    Active(Transition<'s>),
    Past(Past),
    Open(Vacant<'s>, Peer<'h, R>),
    Full(Peer<'h, R>),
    Exhausted(stream::Id),
}

pub(crate) struct Vacant<'a> {
    id: stream::Nonzero,
    index: map::Vacancy<&'a mut flat::Table<stream::Key>, u64>,
    slot: slab::raw::Vacant<'a, Record>,
    count: &'a mut usize,
}

pub(in crate::conn) struct Transition<'a, I = map::Found<&'a mut flat::Table<stream::Key>>> {
    index: I,
    slot: slab::raw::Occupied<'a, Record>,
    wakes: &'a mut keyed::Fifo<stream::Key, Send>,
    count: &'a mut usize,
}

pub struct Store<R: crate::Role> {
    role: marker::PhantomData<R>,
    by_id: flat::Table<stream::Key>,
    streams: slab::Store<Record>,
    local: usize,
    peer: usize,
}

impl<R: crate::Role> Store<R> {
    pub(crate) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        let capacity = plan.capacity();
        Ok(Self {
            role: marker::PhantomData,
            by_id: flat::Table::try_new(plan)?,
            streams: slab::Store::<Record>::try_new(capacity)?,
            local: 0,
            peer: 0,
        })
    }

    pub(crate) fn vacant(
        &mut self,
        nonzero: stream::Nonzero,
    ) -> Result<Vacant<'_>, conn::Admission> {
        use map::Entry;

        let id = nonzero.get();
        let Self {
            by_id,
            streams,
            local,
            peer,
            ..
        } = self;
        let full = conn::Admission::Full {
            stream: id,
            used: streams.len(),
            limit: streams.capacity(),
        };
        let index = match by_id.try_entry(u64::from(id.into_u32()), |key| key.id() == id) {
            Some(Entry::Vacant(entry)) => entry,
            Some(Entry::Occupied(_)) => return Err(conn::Admission::Duplicate(id)),
            None => return Err(full),
        };
        let slot = slab::raw::Vacant::try_new(streams).map_err(|error| match error {
            slab::Vacancy::Full => full,
            slab::Vacancy::IdentityExhausted => conn::Admission::IdentityExhausted(id),
        })?;
        let count = if History::<R>::is_local(id) {
            local
        } else {
            peer
        };
        Ok(Vacant {
            id: nonzero,
            index,
            slot,
            count,
        })
    }

    pub(crate) fn lookup<'a>(
        &'a mut self,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Lookup<'a> {
        let id = proof.get();
        let key = match self
            .by_id
            .get(u64::from(id.into_u32()), |key| key.id() == id)
            .copied()
        {
            Some(key) => key,
            None => return Lookup::Class(history.classify(proof)),
        };
        match self.slot_mut(key) {
            Some(record) => match record.into_mut().state.active_mut() {
                Some(active) => Lookup::Active(key, active),
                None => Lookup::Class(Past::Closed),
            },
            None => Lookup::Class(history.classify(proof)),
        }
    }

    pub fn get(&self, id: stream::Id) -> Option<(stream::Key, &Active)> {
        self.find(id.nonzero()?)
    }

    pub(crate) fn find(&self, id: stream::Nonzero) -> Option<(stream::Key, &Active)> {
        let key = self
            .by_id
            .get(u64::from(id.get().into_u32()), |key| key.nonzero() == id)
            .copied()?;
        let active = self.record_at(key)?;
        Some((key, active))
    }

    pub fn record_at(&self, key: stream::Key) -> Option<&Active> {
        self.slot(key)?.state.active()
    }

    pub(crate) fn active_mut(&mut self, key: stream::Key) -> Option<&mut Active> {
        self.slot_mut(key)?.into_mut().state.active_mut()
    }

    pub fn capacity(&self) -> usize {
        self.streams.capacity()
    }

    pub fn active_len(&self) -> usize {
        self.local + self.peer
    }

    pub(crate) fn local_len(&self) -> usize {
        self.local
    }

    pub(crate) fn has_owner(&self, key: stream::Key) -> bool {
        let Some(record) = self.slot(key) else {
            return false;
        };
        !matches!(record.state, State::Reset(_, Closed::None))
    }

    /// # Safety
    /// This key has its first prepared duplex response and no intervening registry transition.
    pub(crate) unsafe fn hold(&mut self, key: stream::Key) {
        if let Some(mut slot) = self.slot_mut(key) {
            unsafe { slot.get_mut().state.write().hold() };
        }
    }

    pub(crate) fn release(&mut self, key: stream::Key, notice: Notice) {
        let Some(mut slot) = self.slot_mut(key) else {
            return;
        };
        if slot.get_mut().state.release(notice).is_break() {
            slot.discard();
        }
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn unhold(&mut self, key: stream::Key) {
        let Some(mut slot) = self.slot_mut(key) else {
            return;
        };
        let released = match &mut slot.get_mut().state {
            State::Active(active) => {
                unsafe { active.release() };
                ControlFlow::Continue(())
            }
            State::Reset(_, owner) => {
                if unsafe { owner.unhold() }.is_break() {
                    *owner = Closed::None;
                }
                ControlFlow::Continue(())
            }
            State::Closed(owner) => unsafe { owner.unhold() },
        };
        if released.is_break() {
            slot.discard();
        }
    }

    fn slot(&self, key: stream::Key) -> Option<&Record> {
        let record = self.streams.value_at(key.slot())?;
        (record.key == key).then_some(record)
    }

    fn slot_mut(&mut self, key: stream::Key) -> Option<slab::raw::Occupied<'_, Record>> {
        let slot = slab::raw::Occupied::at(&mut self.streams, key.slot())?;
        if slot.get().key != key {
            return None;
        }
        Some(slot)
    }
}

impl Vacant<'_> {
    pub(crate) fn key(&self) -> stream::Key {
        stream::Key::from_parts(self.id, self.slot.index())
    }

    pub(crate) fn insert(
        self,
        stream: stream::Lifecycle,
        send: u32,
        recv: u32,
        left: u64,
        end: bool,
    ) -> stream::Key {
        use flow::Window;

        let key = self.key();
        let Self {
            id: _,
            index,
            slot,
            count,
        } = self;
        let active = Active {
            state: stream.state,
            method: stream.method,
            content: stream.content,
            peer: if end {
                Live::End
            } else {
                match stream.peer_section {
                    Section::Initial => Live::Initial,
                    Section::Trailing => Live::Trailing,
                }
            },
            send_window: Window::with(send as i32),
            recv_window: recv,
            remaining: left,
        };
        slot.insert(Record {
            key,
            send: keyed::Link::from(links::Index::from(key)),
            state: State::Active(active),
        });
        index.insert(key);
        *count += 1;
        key
    }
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
            .map(|entry| {
                entry.remove();
            })
            .ok_or(conn::Error::InactiveStream(key))
    }
}

impl<'s, 'h, R: crate::Role> Admission<'s, 'h, R> {
    pub(crate) fn new(
        store: &'s mut Store<R>,
        wakes: &'s mut keyed::Fifo<stream::Key, Send>,
        history: &'h mut History<R>,
        proof: stream::Nonzero,
        limit: usize,
    ) -> Self {
        use map::Entry;

        let id = proof.get();
        let Store {
            by_id,
            streams,
            peer: count,
            local,
            ..
        } = store;
        let index = match by_id.try_entry(u64::from(id.into_u32()), |key| key.id() == id) {
            Some(Entry::Occupied(index)) => {
                let key = *index.get();
                let Some(slot) = slab::raw::Occupied::at(streams, key.slot()) else {
                    return Self::Past(history.classify(proof));
                };
                if slot.get().state.active().is_none() {
                    return Self::Past(Past::Closed);
                }
                let count = if History::<R>::is_local(id) {
                    local
                } else {
                    count
                };
                return Self::Active(Transition {
                    index,
                    slot,
                    wakes,
                    count,
                });
            }
            Some(Entry::Vacant(entry)) => Some(entry),
            None => None,
        };
        let past = history.classify(proof);
        if past != Past::Idle {
            return Self::Past(past);
        }
        let peer = match history.peer(proof) {
            Some(peer) => peer,
            None => return Self::Past(Past::Idle),
        };
        let Some(index) = index else {
            return Self::Full(peer);
        };
        if *count >= limit {
            return Self::Full(peer);
        }
        let slot = match slab::raw::Vacant::try_new(streams) {
            Ok(slot) => slot,
            Err(slab::Vacancy::Full) => return Self::Full(peer),
            Err(slab::Vacancy::IdentityExhausted) => return Self::Exhausted(id),
        };
        Self::Open(
            Vacant {
                id: proof,
                index,
                slot,
                count,
            },
            peer,
        )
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
        let Store {
            by_id,
            streams,
            local,
            peer,
            ..
        } = store;
        let Some(index) = by_id.occupied(u64::from(id.into_u32()), |key| key.id() == id) else {
            return Err(history.classify(proof));
        };
        let key = *index.get();
        let Some(slot) = slab::raw::Occupied::at(streams, key.slot()) else {
            return Err(history.classify(proof));
        };
        if slot.get().state.active().is_none() {
            return Err(Past::Closed);
        }
        let count = if History::<R>::is_local(id) {
            local
        } else {
            peer
        };
        Ok(Self {
            index,
            slot,
            wakes,
            count,
        })
    }

    fn try_new<R: crate::Role>(
        store: &'a mut Store<R>,
        wakes: &'a mut keyed::Fifo<stream::Key, Send>,
        key: stream::Key,
    ) -> Option<Self> {
        let Store {
            by_id,
            streams,
            local,
            peer,
            ..
        } = store;
        let index = by_id.occupied(u64::from(key.id().into_u32()), |entry| *entry == key)?;
        let slot = slab::raw::Occupied::at(streams, key.slot())?;
        if slot.get().state.active().is_none() {
            return None;
        }
        let count = if History::<R>::is_local(key.id()) {
            local
        } else {
            peer
        };
        Some(Self {
            index,
            slot,
            wakes,
            count,
        })
    }
}

impl<'a> Transition<'a, &'a mut flat::Table<stream::Key>> {
    /// # Safety
    /// This key remains active under the same exclusive connection loan.
    pub(in crate::conn) unsafe fn selected<R: crate::Role>(
        store: &'a mut Store<R>,
        wakes: &'a mut keyed::Fifo<stream::Key, Send>,
        key: stream::Key,
    ) -> Self {
        let Store {
            by_id,
            streams,
            local,
            peer,
            ..
        } = store;
        let slot = slab::raw::Occupied::from_live(unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((streams, links::Index::from(key)))
        });
        let count = if History::<R>::is_local(key.id()) {
            local
        } else {
            peer
        };
        Self {
            index: by_id,
            slot,
            wakes,
            count,
        }
    }
}

impl<I: Remove> Transition<'_, I> {
    pub(crate) fn key(&self) -> stream::Key {
        self.slot.get().key
    }

    pub(in crate::conn) fn get(&self) -> &Active {
        // SAFETY: both issuers retain this original active slot exclusively.
        unsafe { self.slot.get().state.read() }
    }

    pub(in crate::conn) fn active(&mut self) -> &mut Active {
        // SAFETY: both issuers retain this original active slot exclusively.
        unsafe { self.slot.get_mut().state.write() }
    }

    pub(in crate::conn) fn remove(self, reset: bool) -> I::Output {
        let Self {
            index,
            slot,
            wakes,
            count,
        } = self;
        let mut slot = Wake::clear(slot, wakes).release();
        let owner = unsafe { slot.get_mut().state.write() }.peer.retire(reset);
        let result = owner.finish(index, slot);
        *count -= 1;
        result
    }

    pub(in crate::conn) fn reset(
        self,
        error: numbers::ErrorCode,
        head: &mut Option<stream::Key>,
        resets: &mut usize,
        notify: bool,
    ) {
        let key = self.slot.get().key;
        let mut slot = Wake::clear(self.slot, self.wakes).release();
        let owner = unsafe { slot.get_mut().state.write() }.peer.retire(notify);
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

#[repr(C)]
struct ResetRecord {
    tag: u8,
    value: ResetState,
    owner: Closed,
}

#[repr(u8)]
enum Ending {
    Trailing = Live::Trailing as u8,
    Duplex = Live::Duplex as u8,
}

#[repr(u8)]
enum Holding {
    Trailing = Live::Trailing as u8,
    End = Live::End as u8,
}

#[repr(u8)]
enum DuplexLive {
    Duplex = Live::Duplex as u8,
    End = Live::DuplexEnd as u8,
}

#[repr(u8)]
enum DuplexClosed {
    Duplex = Closed::Duplex as u8,
    End = Closed::DuplexEnd as u8,
    Reset = Closed::DuplexReset as u8,
}

const _: () = {
    assert!(Ending::Trailing as u8 == Live::Trailing as u8);
    assert!(Ending::Duplex as u8 == Live::Duplex as u8);
    assert!(Holding::Trailing as u8 == Live::Trailing as u8);
    assert!(Holding::End as u8 == Live::End as u8);
    assert!(DuplexLive::Duplex as u8 == Live::Duplex as u8);
    assert!(DuplexLive::End as u8 == Live::DuplexEnd as u8);
    assert!(DuplexClosed::Duplex as u8 == Closed::Duplex as u8);
    assert!(DuplexClosed::End as u8 == Closed::DuplexEnd as u8);
    assert!(DuplexClosed::Reset as u8 == Closed::DuplexReset as u8);
    assert!(mem::size_of::<Live>() == mem::size_of::<Ending>());
    assert!(mem::size_of::<Live>() == mem::size_of::<Holding>());
    assert!(mem::size_of::<Live>() == mem::size_of::<DuplexLive>());
    assert!(mem::size_of::<Closed>() == mem::size_of::<DuplexClosed>());
    assert!(mem::align_of::<Live>() == mem::align_of::<Ending>());
    assert!(mem::align_of::<Live>() == mem::align_of::<Holding>());
    assert!(mem::align_of::<Live>() == mem::align_of::<DuplexLive>());
    assert!(mem::align_of::<Closed>() == mem::align_of::<DuplexClosed>());
    assert!(mem::size_of::<State>() >= mem::size_of::<ActiveState>());
    assert!(mem::size_of::<State>() >= mem::size_of::<ResetRecord>());
    assert!(mem::align_of::<State>() >= mem::align_of::<ActiveState>());
    assert!(mem::align_of::<State>() >= mem::align_of::<ResetRecord>());
};
