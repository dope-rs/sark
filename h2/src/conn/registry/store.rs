use core::marker;

use o3::{
    alloc,
    depot::{
        arena::slab,
        map,
        map::flat,
        queue::{indexed::keyed, links},
    },
};

use crate::{
    conn,
    conn::registry::{Active, Changes, History, Past, Peer, Registry, Update, Wake},
    flow,
    frame::numbers,
    stream,
};

#[repr(u8)]
enum State {
    Active(Active),
    Reset(ResetState, Closed),
    Closed(Closed),
}

#[repr(u8)]
#[derive(Clone, Copy)]
pub(super) enum Live {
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
    fn release(&mut self, notice: Notice) -> bool {
        *self = match (*self, notice) {
            (Self::End, Notice::End | Notice::Cancel)
            | (Self::Reset, Notice::Reset | Notice::Cancel) => return true,
            (Self::DuplexEnd, Notice::End | Notice::Cancel)
            | (Self::DuplexReset, Notice::Reset | Notice::Cancel) => Self::Duplex,
            (phase, _) => phase,
        };
        false
    }
}

impl State {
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

    fn owns_exchange(&self) -> bool {
        !matches!(self, Self::Reset(_, Closed::None))
    }

    fn release(&mut self, notice: Notice) -> bool {
        match self {
            Self::Active(active) => {
                active.peer = match (active.peer, notice) {
                    (Live::End, Notice::End | Notice::Cancel) => Live::Trailing,
                    (Live::DuplexEnd, Notice::End | Notice::Cancel) => Live::Duplex,
                    (phase, _) => phase,
                };
            }
            Self::Reset(_, owner) => {
                if owner.release(notice) {
                    *owner = Closed::None;
                }
            }
            Self::Closed(owner) => return owner.release(notice),
        }
        false
    }
}

pub(in crate::conn) struct Record {
    pub(super) key: stream::Key,
    pub(super) send: keyed::Link<stream::Key, Send>,
    state: State,
}

impl Wake<'_> {
    pub(super) fn update<E>(
        mut self,
        edit: impl FnOnce(&mut Active) -> Result<(), E>,
    ) -> Result<Update, E> {
        let Some(active) = self.entry.get_mut().state.active_mut() else {
            return Ok(Update::Past(Past::Closed));
        };
        let blocked = active.send_window.is_stalled();
        edit(active)?;
        if blocked
            && !active.send_window.is_stalled()
            && let Ok(vacant) = keyed::Slot::try_vacant(self)
        {
            vacant.push::<false>();
        }
        Ok(Update::Applied)
    }
}

pub(in crate::conn) enum Send {}

pub(crate) enum Lookup<'a> {
    Active(stream::Key, &'a mut Active),
    Class(Past),
}

pub(crate) enum Admission<'s, 'h, R: crate::Role, T> {
    Active(T),
    Past(Past),
    Open(Vacant<'s>, Peer<'h, R>),
    Full(Peer<'h, R>),
    Exhausted(stream::Id),
}

/// The caller decides while borrowing the original active record; the store
/// applies the transition through the same occupied entry after that borrow ends.
pub(crate) enum Action<T> {
    Keep(T),
    Remove(T),
    Reset(numbers::ErrorCode, bool, T),
}

type Occupied<'a> = slab::Occupied<'a, Record>;

pub(crate) struct Vacant<'a> {
    id: stream::Nonzero,
    index: map::Vacancy<&'a mut flat::Table<stream::Key>, u64>,
    slot: slab::raw::Vacant<'a, Record>,
    count: &'a mut usize,
}

pub(in crate::conn) struct Transition<'a, I = map::Found<&'a mut flat::Table<stream::Key>>> {
    index: I,
    slot: Occupied<'a>,
    wakes: &'a mut keyed::Fifo<stream::Key, Send>,
    count: &'a mut usize,
}

pub(super) struct Reset<'a> {
    index: map::Found<&'a mut flat::Table<stream::Key>>,
    slot: Occupied<'a>,
    error: numbers::ErrorCode,
    next: Option<stream::Key>,
}

pub(crate) struct Store<R: crate::Role> {
    role: marker::PhantomData<R>,
    pub(super) by_id: flat::Table<stream::Key>,
    pub(super) streams: slab::Store<Record>,
    local_count: usize,
    peer_count: usize,
}

impl<R: crate::Role> Store<R> {
    pub(crate) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        let capacity = plan.capacity();
        Ok(Self {
            role: marker::PhantomData,
            by_id: flat::Table::try_new(plan)?,
            streams: slab::Store::<Record>::try_new(capacity)?,
            local_count: 0,
            peer_count: 0,
        })
    }

    fn edit<'a, I, T, E>(
        index: map::Found<&'a mut flat::Table<stream::Key>>,
        mut slot: Occupied<'a>,
        count: &'a mut usize,
        changes: Changes<'a>,
        input: I,
        edit: impl FnOnce(stream::Key, &mut Active, I) -> Result<Action<T>, E>,
    ) -> Result<Result<T, I>, E> {
        let key = *index.get();
        let record = slot.get_mut();
        let Some(active) = record.state.active_mut() else {
            return Ok(Err(input));
        };
        let value = match edit(key, active, input)? {
            Action::Keep(value) => value,
            Action::Remove(value) => {
                Transition {
                    index,
                    slot,
                    wakes: changes.wakes,
                    count,
                }
                .remove(false);
                value
            }
            Action::Reset(error, notify, value) => {
                Transition {
                    index,
                    slot,
                    wakes: changes.wakes,
                    count,
                }
                .reset(error, *changes.head, notify);
                *changes.head = Some(key);
                *changes.count += 1;
                value
            }
        };
        Ok(Ok(value))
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
            local_count: local,
            peer_count: peer,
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
            Some(record) => match record.state.active_mut() {
                Some(active) => Lookup::Active(key, active),
                None => Lookup::Class(Past::Closed),
            },
            None => Lookup::Class(history.classify(proof)),
        }
    }

    pub(crate) fn key(&self, id: stream::Nonzero) -> Option<stream::Key> {
        let key = self
            .by_id
            .get(u64::from(id.get().into_u32()), |key| key.nonzero() == id)
            .copied()?;
        self.record_at(key)?;
        Some(key)
    }

    pub(crate) fn record_at(&self, key: stream::Key) -> Option<&Active> {
        self.slot(key)?.state.active()
    }

    pub(crate) fn active_mut(&mut self, key: stream::Key) -> Option<&mut Active> {
        self.slot_mut(key)?.state.active_mut()
    }

    pub(super) fn entry<'a>(
        &'a mut self,
        key: stream::Key,
        wakes: &'a mut keyed::Fifo<stream::Key, Send>,
    ) -> Option<Transition<'a>> {
        let Self {
            by_id,
            streams,
            local_count: local,
            peer_count: peer,
            ..
        } = self;
        let index = by_id.occupied(u64::from(key.id().into_u32()), |entry| *entry == key)?;
        let slot = slab::Occupied::at(streams, key.index() as u32)?;
        if slot.get().state.active().is_none() {
            return None;
        }
        let count = if History::<R>::is_local(key.id()) {
            local
        } else {
            peer
        };
        Some(Transition {
            index,
            slot,
            wakes,
            count,
        })
    }

    /// # Safety
    /// This key remains active under the same exclusive connection loan.
    pub(in crate::conn) unsafe fn selected<'a>(
        &'a mut self,
        key: stream::Key,
        wakes: &'a mut keyed::Fifo<stream::Key, Send>,
    ) -> Transition<'a, &'a mut flat::Table<stream::Key>> {
        let Self {
            by_id,
            streams,
            local_count,
            peer_count,
            ..
        } = self;
        let slot = slab::Occupied::from_live(unsafe {
            o3::depot::raw::Proof::<_, o3::depot::index::Initialized<()>>::new((
                streams,
                links::Index::from(key),
            ))
        });
        let count = if History::<R>::is_local(key.id()) {
            local_count
        } else {
            peer_count
        };
        Transition {
            index: by_id,
            slot,
            wakes,
            count,
        }
    }

    pub(super) fn reset(&mut self, key: stream::Key) -> Option<Reset<'_>> {
        let Self { by_id, streams, .. } = self;
        let index = by_id.occupied(u64::from(key.id().into_u32()), |entry| *entry == key)?;
        let slot = slab::Occupied::at(streams, key.index() as u32)?;
        let ResetState { error, next } = slot.get().state.reset()?;
        Some(Reset {
            index,
            slot,
            error,
            next,
        })
    }

    pub(crate) fn capacity(&self) -> usize {
        self.streams.capacity()
    }

    pub(crate) fn active_len(&self) -> usize {
        self.local_count + self.peer_count
    }

    pub(crate) fn local_len(&self) -> usize {
        self.local_count
    }

    pub(crate) fn owns_exchange(&self, key: stream::Key) -> bool {
        self.slot(key)
            .is_some_and(|record| record.state.owns_exchange())
    }

    /// # Safety
    /// This key has its first prepared duplex response and no intervening registry transition.
    pub(crate) unsafe fn hold_duplex(&mut self, key: stream::Key) {
        if let Some(record) = self.slot_mut(key) {
            let active = unsafe { raw::active(&mut record.state) };
            unsafe { raw::hold(&mut active.peer) };
        }
    }

    pub(crate) fn release(&mut self, key: stream::Key, notice: Notice) {
        let Some(mut slot) = self.release_slot(key) else {
            return;
        };
        if slot.get_mut().state.release(notice) {
            slot.discard();
        }
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn release_duplex(&mut self, key: stream::Key) {
        let Some(mut slot) = self.release_slot(key) else {
            return;
        };
        let released = match &mut slot.get_mut().state {
            State::Active(active) => {
                unsafe { raw::release_live(&mut active.peer) };
                false
            }
            State::Reset(_, owner) => {
                if unsafe { raw::release_closed(owner) } {
                    *owner = Closed::None;
                }
                false
            }
            State::Closed(owner) => unsafe { raw::release_closed(owner) },
        };
        if released {
            slot.discard();
        }
    }

    fn release_slot(&mut self, key: stream::Key) -> Option<Occupied<'_>> {
        let slot = slab::Occupied::at(&mut self.streams, key.slot())?;
        if slot.get().key != key {
            return None;
        }
        Some(slot)
    }

    fn slot(&self, key: stream::Key) -> Option<&Record> {
        let record = self.streams.value_at(key.slot())?;
        (record.key == key).then_some(record)
    }

    fn slot_mut(&mut self, key: stream::Key) -> Option<&mut Record> {
        let record = slab::Occupied::at(&mut self.streams, key.slot())?.into_mut();
        (record.key == key).then_some(record)
    }
}

impl<R: crate::Role> Registry<R> {
    pub(crate) fn admit<'s, 'h, T, E>(
        &'s mut self,
        history: &'h mut History<R>,
        proof: stream::Nonzero,
        limit: usize,
        edit: impl FnOnce(stream::Key, &mut Active) -> Result<Action<T>, E>,
    ) -> Result<Admission<'s, 'h, R, T>, E> {
        use map::Entry;

        let id = proof.get();
        let Store {
            by_id,
            streams,
            peer_count: count,
            local_count,
            ..
        } = &mut self.store;
        let index = match by_id.try_entry(u64::from(id.into_u32()), |key| key.id() == id) {
            Some(Entry::Occupied(entry)) => {
                let key = *entry.get();
                let Some(slot) = slab::Occupied::at(streams, key.slot()) else {
                    return Ok(Admission::Past(history.classify(proof)));
                };
                let count = if History::<R>::is_local(id) {
                    local_count
                } else {
                    count
                };
                return Store::<R>::edit(
                    entry,
                    slot,
                    count,
                    Changes {
                        wakes: &mut self.send_wakes,
                        head: &mut self.pending_reset,
                        count: &mut self.reset_count,
                    },
                    (),
                    |key, active, ()| edit(key, active),
                )
                .map(|result| match result {
                    Ok(value) => Admission::Active(value),
                    Err(()) => Admission::Past(Past::Closed),
                });
            }
            Some(Entry::Vacant(entry)) => Some(entry),
            None => None,
        };
        let past = history.classify(proof);
        if past != Past::Idle {
            return Ok(Admission::Past(past));
        }
        let peer = match history.peer(proof) {
            Some(peer) => peer,
            None => return Ok(Admission::Past(Past::Idle)),
        };
        let Some(index) = index else {
            return Ok(Admission::Full(peer));
        };
        if *count >= limit {
            return Ok(Admission::Full(peer));
        }
        let slot = match slab::raw::Vacant::try_new(streams) {
            Ok(slot) => slot,
            Err(slab::Vacancy::Full) => return Ok(Admission::Full(peer)),
            Err(slab::Vacancy::IdentityExhausted) => return Ok(Admission::Exhausted(id)),
        };
        Ok(Admission::Open(
            Vacant {
                id: proof,
                index,
                slot,
                count,
            },
            peer,
        ))
    }

    pub(crate) fn visit<I, T, E>(
        &mut self,
        history: &History<R>,
        proof: stream::Nonzero,
        input: I,
        edit: impl FnOnce(stream::Key, &mut Active, I) -> Result<Action<T>, E>,
    ) -> Result<Result<T, (Past, I)>, E> {
        let id = proof.get();
        let Some(index) = self
            .store
            .by_id
            .occupied(u64::from(id.into_u32()), |key| key.id() == id)
        else {
            return Ok(Err((history.classify(proof), input)));
        };
        let key = *index.get();
        let Some(slot) = slab::Occupied::at(&mut self.store.streams, key.slot()) else {
            return Ok(Err((history.classify(proof), input)));
        };
        let count = if History::<R>::is_local(id) {
            &mut self.store.local_count
        } else {
            &mut self.store.peer_count
        };
        Store::<R>::edit(
            index,
            slot,
            count,
            Changes {
                wakes: &mut self.send_wakes,
                head: &mut self.pending_reset,
                count: &mut self.reset_count,
            },
            input,
            edit,
        )
        .map(|value| value.map_err(|input| (Past::Closed, input)))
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
        remaining: u64,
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
                    sark_core::manifold::stream::Section::Initial => Live::Initial,
                    sark_core::manifold::stream::Section::Trailing => Live::Trailing,
                }
            },
            send_window: Window::with(send as i32),
            recv_window: recv,
            remaining,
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

impl<I: Remove> Transition<'_, I> {
    pub(in crate::conn) fn get(&self) -> &Active {
        // SAFETY: both issuers retain this original active slot exclusively.
        unsafe { raw::active_ref(&self.slot.get().state) }
    }

    pub(in crate::conn) fn active(&mut self) -> &mut Active {
        // SAFETY: both issuers retain this original active slot exclusively.
        unsafe { raw::active(&mut self.slot.get_mut().state) }
    }

    pub(in crate::conn) fn remove(self, reset: bool) -> I::Output {
        let Self {
            index,
            slot,
            wakes,
            count,
        } = self;
        let mut slot = Wake::clear(slot, wakes).release();
        let owner = unsafe { raw::active(&mut slot.get_mut().state) }
            .peer
            .retire(reset);
        let result = finish(index, slot, owner);
        *count -= 1;
        result
    }

    pub(in crate::conn) fn reset(
        self,
        error: numbers::ErrorCode,
        next: Option<stream::Key>,
        notify: bool,
    ) {
        let mut slot = Wake::clear(self.slot, self.wakes).release();
        let owner = unsafe { raw::active(&mut slot.get_mut().state) }
            .peer
            .retire(notify);
        slot.get_mut().state = State::Reset(ResetState { error, next }, owner);
        *self.count -= 1;
    }
}

impl Reset<'_> {
    pub(super) fn key(&self) -> stream::Key {
        self.slot.get().key
    }

    pub(super) const fn error(&self) -> numbers::ErrorCode {
        self.error
    }

    pub(super) const fn next(&self) -> Option<stream::Key> {
        self.next
    }

    pub(super) fn finish(self) {
        let owner = unsafe { raw::reset_owner(&self.slot.get().state) };
        finish(self.index, self.slot, owner);
    }
}

fn finish<I: Remove>(index: I, mut slot: Occupied<'_>, owner: Closed) -> I::Output {
    let result = index.remove(slot.get().key);
    match owner {
        Closed::None => slot.discard(),
        owner => slot.get_mut().state = State::Closed(owner),
    }
    result
}

pub(super) mod raw {
    use super::{Active, Closed, Live, ResetState, State};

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

    pub(super) unsafe fn active_ref(state: &State) -> &Active {
        unsafe { &(*std::ptr::from_ref(state).cast::<ActiveState>()).value }
    }

    pub(super) unsafe fn active(state: &mut State) -> &mut Active {
        unsafe { &mut (*std::ptr::from_mut(state).cast::<ActiveState>()).value }
    }

    pub(super) unsafe fn reset_owner(state: &State) -> Closed {
        unsafe {
            std::ptr::addr_of!((*std::ptr::from_ref(state).cast::<ResetRecord>()).owner).read()
        }
    }

    pub(in crate::conn::registry) unsafe fn queue_end(peer: &mut Live) {
        let ending = unsafe { &*std::ptr::from_mut(peer).cast::<Ending>() };
        *peer = match ending {
            Ending::Trailing => Live::End,
            Ending::Duplex => Live::DuplexEnd,
        };
    }

    pub(super) unsafe fn hold(peer: &mut Live) {
        let holding = unsafe { &*std::ptr::from_mut(peer).cast::<Holding>() };
        *peer = match holding {
            Holding::Trailing => Live::Duplex,
            Holding::End => Live::DuplexEnd,
        };
    }

    pub(super) unsafe fn release_live(peer: &mut Live) {
        let duplex = unsafe { &*std::ptr::from_mut(peer).cast::<DuplexLive>() };
        *peer = match duplex {
            DuplexLive::Duplex => Live::Trailing,
            DuplexLive::End => Live::End,
        };
    }

    pub(super) unsafe fn release_closed(owner: &mut Closed) -> bool {
        let duplex = unsafe { &*std::ptr::from_mut(owner).cast::<DuplexClosed>() };
        *owner = match duplex {
            DuplexClosed::Duplex => return true,
            DuplexClosed::End => Closed::End,
            DuplexClosed::Reset => Closed::Reset,
        };
        false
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
        assert!(std::mem::size_of::<Live>() == std::mem::size_of::<Ending>());
        assert!(std::mem::size_of::<Live>() == std::mem::size_of::<Holding>());
        assert!(std::mem::size_of::<Live>() == std::mem::size_of::<DuplexLive>());
        assert!(std::mem::size_of::<Closed>() == std::mem::size_of::<DuplexClosed>());
        assert!(std::mem::align_of::<Live>() == std::mem::align_of::<Ending>());
        assert!(std::mem::align_of::<Live>() == std::mem::align_of::<Holding>());
        assert!(std::mem::align_of::<Live>() == std::mem::align_of::<DuplexLive>());
        assert!(std::mem::align_of::<Closed>() == std::mem::align_of::<DuplexClosed>());
        assert!(std::mem::size_of::<State>() >= std::mem::size_of::<ActiveState>());
        assert!(std::mem::size_of::<State>() >= std::mem::size_of::<ResetRecord>());
        assert!(std::mem::align_of::<State>() >= std::mem::align_of::<ActiveState>());
        assert!(std::mem::align_of::<State>() >= std::mem::align_of::<ResetRecord>());
    };
}
