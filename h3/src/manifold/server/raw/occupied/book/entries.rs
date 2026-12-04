use crate::{
    conn::io::write::plan::Plan,
    manifold::{
        Phase,
        encoder::Pending,
        requests::{self, Error, Tag},
        server,
    },
};
use dope_quic::{stream::release, wire::stream};
use o3::{
    alloc,
    depot::{
        self,
        arena::{
            hash::{
                self, errors,
                runtime::{self, Map},
            },
            slab::key,
        },
        queue::links::{self, Hook},
    },
};
use sark_core::{
    body::credit::{self, Discard},
    decode::incoming::Incoming as _,
    life::{self, Event, Outcome},
};
use sark_http::payload::response::{Method, dispatch::chunk::Chunk, status::Code};
use std::{
    marker::PhantomData,
    mem::{MaybeUninit, size_of},
    pin::Pin,
    ptr,
};

pub(in crate::manifold) struct Entries<
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    slots: runtime::Map<Slot<'d, A, M, ID>, Tag>,
    ready: links::raw::Chain,
    blocked: links::raw::Chain,
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Entries<'d, A, M, ID>
{
    pub(super) fn try_new(plan: hash::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: Map::try_new(plan)?,
            ready: links::raw::Chain::new(),
            blocked: links::raw::Chain::new(),
        })
    }

    pub(in crate::manifold) fn insert(
        &mut self,
        owner: requests::Identity,
        entry: server::raw::Entry<
            A::Incoming,
            Code,
            server::raw::Duplex<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
    ) -> Result<requests::Id, errors::Create<Tag>> {
        use requests::Id;
        let stream = owner.stream_id();
        let vacant = self
            .slots
            .try_vacant(stream.number(), |slot| slot.identity.stream_id() == stream)?;
        let value = Slot::new(owner, vacant.index(), entry);
        let key = vacant.insert(value).key();
        Ok(Id::from_entry(owner, key))
    }

    pub(in crate::manifold) fn reserve(
        &mut self,
        owner: requests::Identity,
    ) -> Result<Reserved<'_, 'd, A, M, ID>, errors::Create<Tag>> {
        use crate::manifold::server::raw::Entry;
        let stream = owner.stream_id();
        let vacant = self
            .slots
            .try_vacant(stream.number(), |slot| slot.identity.stream_id() == stream)?;
        let value = Slot::new(owner, vacant.index(), Entry::Reserved);
        let entry = vacant.insert(value);
        Ok(Reserved {
            entry: server::raw::Occupied {
                entry,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            },
        })
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        finished: bool,
    ) -> Option<server::raw::Occupied<'_, 'd, A, M, ID>> {
        let (owner, index) = (owner?, index?);
        let mut entry = self.slots.entry_at(index as usize)?;
        if entry.get().identity != owner {
            return None;
        }
        if finished {
            entry.get_mut().finished = true;
        }
        Some(server::raw::Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    pub(in crate::manifold) fn contains(&self, id: requests::Id) -> bool {
        matches!(self.slots.get(id.entry()), Some(slot) if slot.identity == id.identity())
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity, index: u32) -> Phase {
        self.slots
            .key_value_at(index as usize)
            .filter(|(_, slot)| slot.identity == owner)
            .map_or(Phase::Missing, |(_, slot)| slot.entry.phase())
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        use crate::manifold::server::raw::Entry;
        self.slots
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(in crate::manifold) fn try_id(
        &self,
        key: key::Handle<runtime::Domain<Tag>>,
    ) -> Option<requests::Id> {
        use requests::Id;
        let slot = self.slots.get(key)?;
        Some(Id::from_entry(slot.identity, key))
    }

    pub(in crate::manifold) fn entry(
        &mut self,
        id: requests::Id,
    ) -> Result<server::raw::Occupied<'_, 'd, A, M, ID>, Error> {
        let entry = self.slots.entry(id.entry()).map_err(Error::Lookup)?;
        if entry.get().identity != id.identity() {
            return Err(Error::Identity);
        }
        Ok(server::raw::Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    pub(in crate::manifold::server::raw) fn front<const WAIT: bool>(
        &mut self,
    ) -> Option<server::raw::Occupied<'_, 'd, A, M, ID>> {
        let index = if WAIT {
            self.blocked.first()
        } else {
            self.ready.first()
        }?;
        let live = unsafe {
            depot::raw::Proof::new((
                (&mut self.slots, (&mut self.ready, &mut self.blocked)),
                index,
            ))
        };
        let (entry, (ready, blocked)) = Map::bind(live);
        Some(server::raw::Occupied {
            entry,
            ready,
            blocked,
        })
    }

    pub(in crate::manifold) fn resume(&mut self) {
        if let Some(mut entry) = self.front::<true>() {
            entry.queue::<false, false>();
        }
    }

    pub(in crate::manifold) fn is_empty<const WAIT: bool>(&self) -> bool {
        if WAIT {
            self.blocked.is_empty()
        } else {
            self.ready.is_empty()
        }
    }

    /// Removes every resident entry through its canonical queue membership,
    /// reporting the roots that survived the exhaustive sweep.
    pub(super) fn drain<C: Copy, O, G: credit::Origin>(
        mut self,
        ledger: &mut credit::raw::Ledger<'_, G>,
        mut app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Residual
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        use crate::manifold::server::raw::Entry;
        use requests::Id;
        for index in 0..self.slots.capacity() {
            let Some(slot) = self.slots.entry_at(index) else {
                continue;
            };
            let key = slot.key();
            let mut occupied = server::raw::Occupied {
                entry: slot,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            };
            occupied.idle();
            let mut slot = occupied.entry;
            let id = Id::from_entry(slot.get().identity, key);
            let flow = {
                use life::exchange::Id;
                Id::new(handle, id.stream_id())
            };
            let place = ptr::from_mut(&mut slot.get_mut().entry);
            let release = match unsafe { &mut *place } {
                Entry::Stopped => {
                    slot.discard();
                    continue;
                }
                Entry::Reserved | Entry::Responding(_) => None,
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { server::raw::stop(place) };
                    <A::Incoming>::release(unsafe { loan.into_slot() })
                }
                Entry::Duplex(state) => {
                    drop(unsafe { server::raw::take_slot(place, state) });
                    None
                }
                Entry::Active(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                    None
                }
                Entry::Streaming(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { server::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    None
                }
                Entry::Initial(response, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let response = unsafe { server::raw::take_slot(place, response) };
                    A::cancel(app.as_mut(), task);
                    drop(response);
                    None
                }
                Entry::Chunk(chunk, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { server::raw::take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                    None
                }
                Entry::Finishing => None,
                Entry::Response(response) | Entry::Closing(response) => {
                    drop(unsafe { server::raw::take_slot(place, response) });
                    None
                }
            };
            if let Some(release) = release
                && let Discard::Rejected { release, error } =
                    release.try_discard(ledger, life.body(flow))
            {
                life.diagnostic(&error);
                release.discard(life.body(flow));
            }
            slot.discard();
            flow.retire(life, Outcome::Cancelled);
        }
        Residual {
            entries: self.slots.len(),
            ready: usize::from(!self.ready.is_empty() || !self.blocked.is_empty()),
        }
    }
}

/// Exact roots that survived one exhaustive drain of the resident table.
pub(super) struct Residual {
    pub(super) entries: usize,
    pub(super) ready: usize,
}

pub(in crate::manifold) struct Slot<
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold::server::raw) identity: requests::Identity,
    pub(in crate::manifold::server::raw) finished: bool,
    pub(in crate::manifold::server::raw) method: Method,
    pub(in crate::manifold::server::raw) queue: Queue,
    pub(in crate::manifold) entry: server::raw::Entry<
        A::Incoming,
        Code,
        server::raw::Duplex<'d, A::Duplex>,
        A::Task,
        Pending<'d, M>,
        Plan<Chunk<'d>>,
    >,
    pub(in crate::manifold::server::raw) ready: links::Hook,
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> Slot<'d, A, M, ID> {
    fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: server::raw::Entry<
            A::Incoming,
            Code,
            server::raw::Duplex<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
    ) -> Self {
        Self {
            identity,
            finished: false,
            method: Method::Other,
            queue: Queue::Idle,
            entry,
            ready: Hook::new(index),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::manifold) enum Queue {
    Idle,
    Ready,
    Blocked,
}

const _: () = assert!(size_of::<Queue>() == 1);

#[repr(C)]
pub(in crate::manifold::server::raw) struct Payload<T, U = ()> {
    tag: u8,
    pub(in crate::manifold::server::raw) value: T,
    pub(in crate::manifold::server::raw) other: U,
}

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold::server::raw) entry: server::raw::Occupied<'a, 'd, A, M, ID>,
}

impl<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Reserved<'a, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        let entry = &self.entry.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold) fn discard(self) {
        self.entry.entry.discard();
    }

    pub(in crate::manifold) fn input<O: credit::Origin>(
        self,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (
        server::raw::Input<'a, 'd, A, M, O, ID>,
        credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
    ) {
        let mut live = self.entry;
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let payload = unsafe {
            ptr::addr_of_mut!((*place.cast::<Payload<MaybeUninit<A::Incoming>>>()).value)
        };
        let input = unsafe { ledger.bind_mut(&mut *payload) };
        (
            server::raw::Input {
                live,
                slot,
                origin: PhantomData,
            },
            input,
        )
    }
}
