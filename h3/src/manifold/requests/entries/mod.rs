//! Request records deduplicate QUIC streams before carrier admission and pull work beside ingress.
//! This pre-carrier domain cannot use the carrier-driven [`sark_core::manifold::schedule`] runtime.

use std::{
    convert::Infallible,
    marker::PhantomData,
    mem::MaybeUninit,
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    ptr,
};

use dope::core::{
    driver::schedule::{clock, ready},
    executor::task::storage::fixed::schedule,
};
use dope_quic::{
    conn::{id, scope},
    stream::{self, release},
    wire::stream::Id,
};
use o3::{
    alloc, depot,
    buffer::{hold, write},
    depot::{
        arena::{
            hash,
            hash::{errors, runtime, runtime::entry},
            slab::key,
        },
        index::Initialized,
        queue::links,
    },
    mem::slot,
};
use sark_core::{
    body::credit,
    deadline::timeline,
    decode::incoming::Incoming as _,
    life::{self, exchange, owners},
    manifold::{stream::Boundary, task::response},
};
use sark_http::{
    field::metadata::block,
    payload::response::{dispatch, dispatch::chunk::Chunk},
    request,
};

use crate::{
    conn::io::replies,
    frame,
    manifold::{
        self, encoder,
        requests::{self, duplex},
        server::{self, deadline, deadline::state::State, failure, session::finish},
    },
};

pub(in crate::manifold) mod live;
mod reserved;
mod slots;
pub(in crate::manifold) mod status;

pub(in crate::manifold) use reserved::Reserved;
pub(in crate::manifold) use slots::Entry;

use crate::manifold::Phase;

#[derive(Debug)]
pub enum Tag {}

#[repr(C)]
struct Payload<T, U = ()> {
    tag: u8,
    value: T,
    other: U,
}

pub(in crate::manifold) struct Entries<
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    slots: runtime::Map<Slot<'d, A, M, ID>, Tag>,
    ready: links::raw::Chain,
    blocked: links::raw::Chain,
}

impl<
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> Entries<'d, A, M, ID>
{
    pub(super) fn try_new(plan: hash::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: runtime::Map::try_new(plan)?,
            ready: links::raw::Chain::new(),
            blocked: links::raw::Chain::new(),
        })
    }

    pub(in crate::manifold) fn insert(
        &mut self,
        owner: requests::Identity,
        entry: slots::Storage<'d, A, M, ID>,
    ) -> Result<requests::Id, errors::Create<Tag>> {
        let stream = owner.stream_id();
        let vacant = self.slots.try_vacant(
            stream.number(),
            |slot| slot.identity.stream_id() == stream,
        )?;
        let value = Slot::new(owner, vacant.index(), entry);
        let key = vacant.insert(value).key();
        Ok(requests::Id::from_entry(owner, key))
    }

    pub(in crate::manifold) fn reserve(
        &mut self,
        owner: requests::Identity,
    ) -> Result<Reserved<'_, 'd, A, M, ID>, errors::Create<Tag>> {
        let stream = owner.stream_id();
        let vacant = self.slots.try_vacant(
            stream.number(),
            |slot| slot.identity.stream_id() == stream,
        )?;
        let value = Slot::new(owner, vacant.index(), Entry::Reserved);
        let entry = vacant.insert(value);
        Ok(Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        }
        .reserved())
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: requests::Identity,
        index: u32,
        finished: bool,
    ) -> Option<requests::Id> {
        let mut entry = self.slots.entry_at(index as usize)?;
        if entry.get().identity != owner {
            return None;
        }
        if finished {
            entry.get_mut().finished = true;
        }
        Some(requests::Id::from_entry(owner, entry.key()))
    }

    pub(super) fn find(&self, id: requests::Id) -> Option<&slots::Storage<'d, A, M, ID>> {
        let key = id.entry();
        let slot = self.slots.get(key)?;
        (slot.identity == id.identity()).then_some(&slot.entry)
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity, index: u32) -> Phase {
        self.slots
            .key_value_at(index as usize)
            .filter(|(_, slot)| slot.identity == owner)
            .map_or(Phase::Missing, |(_, slot)| slot.entry.phase())
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        self.slots
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(super) fn try_id(&self, key: key::Handle<runtime::Domain<Tag>>) -> Option<requests::Id> {
        let slot = self.slots.get(key)?;
        Some(requests::Id::from_entry(slot.identity, key))
    }

    pub(in crate::manifold) fn entry(
        &mut self,
        id: requests::Id,
    ) -> Result<Occupied<'_, 'd, A, M, ID>, requests::Error> {
        let entry =
            self.slots.entry(id.entry()).map_err(requests::Error::Lookup)?;
        if entry.get().identity != id.identity() {
            return Err(requests::Error::Identity);
        }
        Ok(Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    pub(super) fn front<const WAIT: bool>(&mut self) -> Option<Occupied<'_, 'd, A, M, ID>> {
        let index = if WAIT {
            self.blocked.first()
        } else {
            self.ready.first()
        }?;
        // SAFETY: the selected chain retains this initialized map row and both queue roots.
        let live = unsafe {
            depot::raw::Proof::new((
                (&mut self.slots, (&mut self.ready, &mut self.blocked)),
                index,
            ))
        };
        let (entry, (ready, blocked)) = runtime::Map::bind(live);
        Some(Occupied {
            entry,
            ready,
            blocked,
        })
    }

    pub(in crate::manifold) fn resume(&mut self) {
        if let Some(entry) = self.front::<true>() {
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
        O: life::Mode<C, Id, Retention = M>,
    {
        for index in 0..self.slots.capacity() {
            let Some(slot) = self.slots.entry_at(index) else {
                continue;
            };
            let key = slot.key();
            let mut occupied = Occupied {
                entry: slot,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            };
            occupied.idle();
            let mut slot = occupied.entry;
            let id = requests::Id::from_entry(slot.get().identity, key);
            let flow = life::exchange::Id::new(handle, id.stream_id());
            let place = ptr::from_mut(&mut slot.get_mut().entry);
            let release = match unsafe { &mut *place } {
                Entry::Stopped => {
                    slot.discard();
                    continue;
                }
                Entry::Reserved | Entry::Responding(_) => None,
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { live::raw::stop(place) };
                    <A::Incoming>::release(unsafe { loan.into_slot() })
                }
                Entry::Duplex(state) => {
                    drop(unsafe { live::raw::take_slot(place, state) });
                    None
                }
                Entry::Active(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { live::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(life::Event::TaskCancelled(flow));
                    None
                }
                Entry::Streaming(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { live::raw::stop(place) };
                    A::cancel(app.as_mut(), task);
                    None
                }
                Entry::Initial(response, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let response = unsafe { live::raw::take_slot(place, response) };
                    A::cancel(app.as_mut(), task);
                    drop(response);
                    None
                }
                Entry::Chunk(chunk, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { live::raw::take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                    None
                }
                Entry::Finishing => None,
                Entry::Response(response) | Entry::Closing(response) => {
                    drop(unsafe { live::raw::take_slot(place, response) });
                    None
                }
            };
            if let Some(release) = release
                && let credit::Discard::Rejected { release, error } =
                    release.try_discard(ledger, life.body(flow))
            {
                life.diagnostic(&error);
                release.discard(life.body(flow));
            }
            slot.discard();
            flow.retire(life, life::Outcome::Cancelled);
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

pub(in crate::manifold) struct Occupied<
    'a,
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold::requests) entry:
        entry::Live<'a, Slot<'d, A, M, ID>, Tag, entry::Occupied>,
    ready: &'a mut links::raw::Chain,
    blocked: &'a mut links::raw::Chain,
}

impl<
    'a,
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> Occupied<'a, 'd, A, M, ID>
{
    pub(in crate::manifold::requests) fn id(&self) -> requests::Id {
        requests::Id::from_entry(self.entry.get().identity, self.entry.key())
    }

    pub(in crate::manifold::requests) fn phase(&self) -> Phase {
        self.entry.get().entry.phase()
    }

    pub(in crate::manifold) fn reserve(self) -> Result<Reserved<'a, 'd, A, M, ID>, Phase> {
        match &self.entry.get().entry {
            Entry::Reserved => Ok(self.reserved()),
            entry => Err(entry.phase()),
        }
    }

    fn reserved(self) -> Reserved<'a, 'd, A, M, ID> {
        Reserved { entry: self }
    }

    fn idle(&mut self) {
        let index = self.entry.slot_index();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = entry::Live::project_raw(live);
        match unsafe { ptr::addr_of!((*slot).queue).read() } {
            status::Queue::Ready => {
                // SAFETY: the row marker names this same root's ready chain.
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.ready, index) }.idle();
            }
            status::Queue::Blocked => {
                // SAFETY: the row marker names this same root's blocked chain.
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.blocked, index) }.idle();
            }
            status::Queue::Idle => return,
        }
        unsafe { ptr::addr_of_mut!((*slot).queue).write(status::Queue::Idle) };
    }

    fn queue<const WAIT: bool, const ROTATE: bool>(mut self) {
        let next = if WAIT {
            status::Queue::Blocked
        } else {
            status::Queue::Ready
        };
        let index = self.entry.slot_index();
        let target = if WAIT { &*self.blocked } else { &*self.ready };
        let current = self.entry.get().queue;
        if current == next {
            if ROTATE {
                // SAFETY: the unchanged marker retains this exact reciprocal membership.
                unsafe { target.rotate(&self, index, &self.entry.get().ready, false) };
            }
            return;
        }
        // SAFETY: the marker selects the exact source chain. Different markers
        // name distinct resident heads; an idle row is detached from both.
        unsafe {
            match current {
                status::Queue::Ready => {
                    let detached = depot::raw::Hooks::chain_unlink(&self, self.ready, index);
                    depot::raw::Hooks::push(&self, detached, target);
                }
                status::Queue::Blocked => {
                    let detached = depot::raw::Hooks::chain_unlink(&self, self.blocked, index);
                    depot::raw::Hooks::push(&self, detached, target);
                }
                status::Queue::Idle => depot::raw::Hooks::chain_push(&self, target, index),
            }
        }
        self.entry.get_mut().queue = next;
    }

    fn wake_if_idle(self) {
        if self.entry.get().queue == status::Queue::Idle {
            self.queue::<false, false>();
        }
    }

    fn remove(mut self) {
        self.idle();
        self.entry.discard();
    }

    fn stop(mut self) {
        if self.entry.get().finished {
            self.remove();
        } else {
            self.idle();
        }
    }

    /// # Safety
    /// field is this occupied row's initialized Duplex payload.
    pub(in crate::manifold) unsafe fn poll_duplex<'scope, L, D, B>(
        self,
        field: *mut duplex::State<'d, A::Duplex>,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut D,
        sink: &mut L,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) -> bool
    where
        L: life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                Id,
                Retention = M,
            > + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: stream::Retain<'d>,
    {
        use crate::{conn::io::Resume, frame, manifold};
        use sark_core::{
            duplex::{input, machine},
            life::{self, exchange, owners::Projection},
        };
        use sark_http::{
            field::Response,
            owner::{self, cause},
            payload::response::status,
        };

        let id = self.id();
        let mut live = self;
        let stream = id.stream_id();
        let target = id.target();
        let flow = exchange::Id::new(handle, stream);
        // The original row and both queue roots stay exclusively owned here.
        let state = unsafe { &mut *field };
        if matches!(state.response, duplex::Response::Pending) {
            let commit = match h3
                .h3_mut()
                .reply()
                .prepare(target, Response::new(status::Code::OK, []))
            {
                Ok(head) => head.commit(None, Boundary::More),
                Err(error) => Err(error),
            };
            match commit {
                Ok(charge) => {
                    state.response = duplex::Response::Sent;
                    sink.observe(life::Event::ResponseCommitted {
                        exchange: flow,
                        body_bytes: 0,
                        charge,
                        linked: Default::default(),
                    });
                }
                Err(error) if h3.h3().queues.is_pressure(&error) => {
                    drop(error);
                    live.queue::<true, false>();
                    return true;
                }
                Err(error) => {
                    live.entry.get_mut().entry = Entry::Stopped;
                    live.remove();
                    sink.failure(failure::Event::Response {
                        conn: handle,
                        stream,
                        error: &error,
                    });
                    let code = error.error_code();
                    drop(error);
                    return finish::duplex(
                        Err(code),
                        h3,
                        deadline,
                        sink,
                        quic,
                        handle,
                        now,
                        id,
                    );
                }
            }
        }

        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let (prepared, feed) = state.input.prepare(output.stage(), &mut Vec::new());
        let step = match prepared {
            Ok(None) => machine::Transaction::Idle,
            Err(error) => machine::Transaction::Violation(error),
            Ok(Some(mut emission)) => {
                let end = emission.end();
                if emission.output().is_none() {
                    match end {
                        machine::End::Open => machine::Transaction::Committed {
                            receipt: (),
                            after: emission.commit(),
                        },
                        machine::End::FinishOutput | machine::End::FinishSession => {
                            match h3.h3_mut().reply().finish(target) {
                                Ok(charge) => {
                                    Projection::new(sink).apply(owner::Effect::new(
                                        flow,
                                        charge,
                                        owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                                    ));
                                    machine::Transaction::Committed {
                                        receipt: (),
                                        after: emission.commit(),
                                    }
                                }
                                Err(error) if h3.h3().queues.is_pressure(&error) => {
                                    emission.pending(())
                                }
                                Err(error) => {
                                    machine::Transaction::Rejected(emission.reject(error))
                                }
                            }
                        }
                    }
                } else {
                    let boundary = match end {
                        machine::End::Open => Boundary::More,
                        machine::End::FinishOutput | machine::End::FinishSession => Boundary::End,
                    };
                    let write = h3
                        .h3_mut()
                        .reply()
                        .send(target, emission.output(), boundary);
                    match write {
                        Ok(charge) => {
                            Projection::new(sink).apply(owner::Effect::new(
                                flow,
                                charge,
                                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                            ));
                            machine::Transaction::Committed {
                                receipt: (),
                                after: emission.commit(),
                            }
                        }
                        Err((error, _)) => {
                            if h3.h3().queues.is_pressure(&error) {
                                emission.pending(())
                            } else {
                                machine::Transaction::Rejected(emission.reject(error))
                            }
                        }
                    }
                }
            }
        };
        let resume = match (&step, &feed) {
            (
                machine::Transaction::Pending { .. }
                | machine::Transaction::Committed {
                    after: machine::After::Idle | machine::After::Turn,
                    ..
                },
                input::Feed::Consumed(_),
            ) => Resume::Ready,
            _ => Resume::Idle,
        };
        if let input::Feed::Consumed(bytes) = feed
            && let Err(error) = h3.ingress().release(quic, stream, bytes)
        {
            manifold::close_connection_scoped(quic, error.code());
            drop(error);
            drop(step);
            live.idle();
            return false;
        }
        if matches!(resume, Resume::Ready)
            && let Err(error) = h3.ingress().resume(quic, stream)
        {
            manifold::close_connection_scoped(quic, error.code());
            drop(error);
            drop(step);
            live.idle();
            return false;
        }
        match step {
            machine::Transaction::Idle => {
                match state.input.work() {
                    input::Work::Idle => live.idle(),
                    input::Work::Ready => live.queue::<false, true>(),
                }
                false
            }
            machine::Transaction::Pending { .. } => {
                live.queue::<true, false>();
                true
            }
            machine::Transaction::Rejected(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                sink.failure(failure::Event::Response {
                    conn: handle,
                    stream,
                    error: &error,
                });
                let code = error.error_code();
                drop(error);
                finish::duplex(
                    Err(code),
                    h3,
                    deadline,
                    sink,
                    quic,
                    handle,
                    now,
                    id,
                )
            }
            machine::Transaction::Violation(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                let code = match error {
                    machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending => {
                        frame::ErrorCode::Internal
                    }
                };
                finish::duplex(
                    Err(code),
                    h3,
                    deadline,
                    sink,
                    quic,
                    handle,
                    now,
                    id,
                )
            }
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                finish::duplex(Ok(()), h3, deadline, sink, quic, handle, now, id)
            }
            machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => {
                live.queue::<false, true>();
                true
            }
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => {
                match state.input.work() {
                    input::Work::Idle => live.idle(),
                    input::Work::Ready => live.queue::<false, true>(),
                }
                true
            }
        }
    }

    /// # Safety
    /// field is this occupied row's initialized Incoming payload from this account.
    pub(in crate::manifold) unsafe fn drive<'scope, L, D, B>(
        mut self,
        account: &mut credit::raw::Account,
        field: *mut A::Incoming,
        router: Pin<&mut A>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        A: 'a,
        L: life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                Id,
                Retention = M,
            > + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: stream::Recv,
    {
        let slot = ptr::from_mut(self.entry.get_mut());
        let live = self;
        account.scope(|mut ledger| {
            // One selected slot and its account issue exactly one native root and input loan.
            let input = unsafe { ledger.bind_mut(&mut *field) };
            unsafe { live::raw::stop(ptr::addr_of_mut!((*slot).entry)) };
            let input = unsafe { input.into_slot() };
            let root = live::Input {
                live,
                slot,
                origin: PhantomData,
            };
            A::poll_incoming(router, root, input, &mut ledger, native, budget, parent)
        })
    }

    pub(in crate::manifold) fn reply_fixed<D, V, O, E, B, S>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        request: request::Id<'d>,
        value: V,
        source: S,
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Retain<'d>,
        V: dispatch::Response<'d, 'd, D, Infallible>,
        S: response::StreamSlot<V::Stream, Owner = ()>,
    {
        let id = self.id();
        let place = ptr::from_mut(self.entry.get_mut());
        let slot = self;
        let entry = unsafe { ptr::addr_of_mut!((*place).entry) };
        let flow = exchange::Id::new(handle, id.stream_id());
        let mut cancel = None;
        let closing;
        let prepared = 'prepare: {
            match unsafe { &mut *entry } {
                Entry::Active(task) => {
                    closing = false;
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { live::raw::stop(entry) };
                    drop(task);
                    life.observe(life::Event::TaskPollReady(flow));
                    if live::raw::cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    ) {
                        break 'prepare Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                    }
                    if let Err(error) =
                        E::transition(deadline, id, timeline::Transition::ResponseReady, now)
                    {
                        break 'prepare Err(deadline::code(error));
                    }
                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                    let mut owner = unsafe { live::raw::vacant(entry.cast::<u8>()) };
                    let metadata = encoder::raw::begin(
                        &mut owner,
                        response::State::Complete(life::Outcome::Completed),
                    );
                    let writer = encoder::Encoder::deferred::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(),
                        id.target(),
                        method,
                        metadata,
                    );
                    let reply = match writer.consume::<D, V, S>(request, value, source) {
                        Ok((reply, ())) => reply,
                        Err(error) => {
                            break 'prepare Err(failure::response(life, handle, id, error));
                        }
                    };
                    Ok(ControlFlow::Break(unsafe {
                        encoder::raw::commit(owner, reply)
                    }))
                }
                current @ (Entry::Response(_) | Entry::Closing(_)) => {
                    closing = matches!(current, Entry::Closing(_));
                    unsafe { live::raw::stop(entry) };
                    let owner = unsafe {
                        live::raw::vacant::<encoder::Pending<'d, M>>(entry.cast::<u8>()).assume_init()
                    };
                    drop(value);
                    encoder::Pending::discard(owner, h3.h3_mut(), id);
                    Err(frame::ErrorCode::Internal)
                }
                Entry::Responding(code) => {
                    let code = *code;
                    closing = true;
                    unsafe { live::raw::stop(entry) };
                    drop(value);
                    if live::raw::cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    ) {
                        break 'prepare Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                    }
                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                    let owner = unsafe { live::raw::vacant(entry.cast::<u8>()) };
                    live::raw::prepare_status(owner, h3.h3_mut(), id, method, code, life, handle)
                        .map(ControlFlow::Break)
                }
                _ => return false,
            }
        };
        // The prepared owner and tag were issued from this same selected payload.
        unsafe {
            slot.send_reply(
                entry.cast(),
                id,
                prepared,
                closing,
                cancel,
                server::Head {
                    h3,
                    deadline,
                    life,
                    conn,
                    handle,
                    now,
                },
            )
        }
    }

    /// # Safety
    /// Tag and every pending owner name this selected root's same response payload.
    unsafe fn send_reply<'pending, L, E, B>(
        self,
        tag: *mut u8,
        id: requests::Id,
        prepared: Result<
            ControlFlow<slot::Occupied<'pending, encoder::Pending<'d, M>>, life::Outcome>,
            frame::ErrorCode,
        >,
        closing: bool,
        cancel: Option<manifold::Error>,
        native: server::Head<'_, '_, 'd, A::Plan, L, E, B, ID>,
    ) -> bool
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Recv,
    {
        let outcome = match prepared {
            Ok(ControlFlow::Break(owner)) => match live::raw::send(
                owner,
                native.h3,
                native.deadline,
                native.life,
                native.handle,
                native.now,
                id,
            ) {
                Ok(ControlFlow::Break(owner)) => {
                    drop(owner.into_uninit());
                    unsafe {
                        tag.cast::<Entry>().write(if closing {
                            Entry::Closing(())
                        } else {
                            Entry::Response(())
                        });
                    }
                    self.queue::<true, false>();
                    return !native.conn.view().is_closing();
                }
                Ok(ControlFlow::Continue(response::State::Complete(outcome))) => Ok(outcome),
                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                    Err(frame::ErrorCode::Internal)
                }
                Err(code) => Err(code),
            },
            Ok(ControlFlow::Continue(outcome)) => Ok(outcome),
            Err(code) => Err(code),
        };
        live::raw::finish_response(
            self,
            native.h3,
            native.deadline,
            native.life,
            native.conn,
            native.handle,
            native.now,
            id,
            closing,
            outcome,
            cancel,
        )
    }

    /// # Safety
    /// The task F is destroyed. body, held and tag name its original Body variant.
    pub(in crate::manifold) unsafe fn reply_stream<
        'plane,
        D,
        V,
        O,
        E,
        B,
        Tag: Copy,
        const N: usize,
    >(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        request: request::Id<'d>,
        value: V,
        entry: schedule::Entry<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
        body: *mut MaybeUninit<V::Stream>,
        held: *mut bool,
        tag: *mut Tag,
        body_tag: Tag,
        quota: [&mut u32; N],
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Retain<'d>,
        V: dispatch::Response<'d, 'd, D, Infallible>,
    {
        const {
            assert!(N <= 1);
        }
        let id = self.id();
        let place = ptr::from_mut(self.entry.get_mut());
        let root = unsafe { ptr::addr_of_mut!((*place).entry) };
        let task = match unsafe { &mut *root } {
            Entry::Active(task) => unsafe { ptr::from_mut(task).read() },
            _ => {
                drop(value);
                // SAFETY: no source was installed after the caller destroyed F.
                unsafe { entry.discard_uninit() };
                for rest in quota {
                    *rest += 1;
                }
                return false;
            }
        };
        unsafe { live::raw::stop(root) };
        let flow = exchange::Id::new(handle, id.stream_id());
        let mut cancel = None;
        life.observe(life::Event::TaskPollReady(flow));
        if live::raw::cancelled(
            h3.ingress().cancelled(conn, id.stream_id(), life, handle),
            &mut cancel,
        ) {
            drop(value);
            unsafe { entry.discard_uninit() };
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            return live::raw::finish_response(
                self,
                h3,
                deadline,
                life,
                conn,
                handle,
                now,
                id,
                false,
                Ok(life::Outcome::Cancelled),
                cancel,
            );
        }
        if let Err(error) = E::transition(deadline, id, timeline::Transition::ResponseReady, now) {
            drop(value);
            unsafe { entry.discard_uninit() };
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            return live::raw::finish_response(
                self,
                h3,
                deadline,
                life,
                conn,
                handle,
                now,
                id,
                false,
                Err(deadline::code(error)),
                cancel,
            );
        }
        let method = unsafe { ptr::addr_of!((*place).method).read() };
        let mut owner = unsafe { live::raw::vacant(root.cast::<u8>()) };
        let metadata = encoder::raw::begin(
            &mut owner,
            response::State::Complete(life::Outcome::Completed),
        );
        let writer = encoder::Encoder::deferred::<O, id::Handle<id::Driver<'d>, ID>>(
            h3.h3_mut(),
            id.target(),
            method,
            metadata,
        );
        let (reply, source) = match writer.consume::<D, V, _>(request, value, unsafe {
            slot::raw::Vacant::new(&mut *body)
        }) {
            Ok(output) => output,
            Err(error) => {
                let code = failure::response(life, handle, id, error);
                unsafe { entry.discard_uninit() };
                for rest in quota {
                    *rest += 1;
                }
                drop(task);
                return live::raw::finish_response(
                    self,
                    h3,
                    deadline,
                    life,
                    conn,
                    handle,
                    now,
                    id,
                    false,
                    Err(code),
                    cancel,
                );
            }
        };
        let owner = unsafe { encoder::raw::commit(owner, reply) };
        if let Some(source) = source {
            drop(source.into_uninit());
            // SAFETY: source initialized the exact final S field; the tag is published last.
            unsafe {
                held.write(true);
                tag.write(body_tag);
            }
            let outcome = match live::raw::send(owner, h3, deadline, life, handle, now, id) {
                Ok(ControlFlow::Break(owner)) => {
                    drop(owner.into_uninit());
                    // SAFETY: Initial and Response share the first R field under repr(u8).
                    unsafe {
                        ptr::addr_of_mut!(
                            (*root.cast::<Payload<encoder::Pending<'d, M>, A::Task>>()).other
                        )
                        .write(task);
                        root.cast::<Entry>()
                            .write(Entry::Initial((), ()));
                    }
                    drop(entry);
                    self.queue::<true, false>();
                    return !conn.view().is_closing();
                }
                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                    unsafe {
                        root.write(Entry::Streaming(task));
                        held.write(false);
                    }
                    entry.wake();
                    self.idle();
                    return !conn.view().is_closing();
                }
                Ok(ControlFlow::Continue(response::State::Complete(outcome))) => Ok(outcome),
                Err(code) => Err(code),
            };
            entry.discard();
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            live::raw::finish_response(
                self,
                h3,
                deadline,
                life,
                conn,
                handle,
                now,
                id,
                false,
                outcome,
                cancel,
            )
        } else {
            // SAFETY: Encoder installed no S; the original F destruction is complete.
            unsafe { entry.discard_uninit() };
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            unsafe {
                self.send_reply(
                    root.cast(),
                    id,
                    Ok(ControlFlow::Break(owner)),
                    false,
                    cancel,
                    server::Head {
                        h3,
                        deadline,
                        life,
                        conn,
                        handle,
                        now,
                    },
                )
            }
        }
    }

    /// # Safety
    /// entry is a complete Body task and held is its original bool field.
    pub(in crate::manifold) unsafe fn reply_chunk<'plane, O, E, B, const N: usize>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        item: Chunk<'d>,
        entry: schedule::Entry<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
        held: *mut bool,
        quota: [&mut u32; N],
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Retain<'d>,
    {
        const {
            assert!(N <= 1);
        }
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let task = match unsafe { &mut *place } {
            Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
            _ => {
                entry.discard();
                for rest in quota {
                    *rest += 1;
                }
                return false;
            }
        };
        unsafe { live::raw::stop(place) };
        let flow = exchange::Id::new(handle, id.stream_id());
        let mut cancel = None;
        let outcome = 'send: {
            if live::raw::cancelled(
                h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                &mut cancel,
            ) {
                break 'send Ok(life::Outcome::Cancelled);
            }
            let plan = match replies::try_data(item) {
                Ok(plan) => plan,
                Err((error, item)) => {
                    let code = failure::response(life, handle, id, error);
                    drop(item);
                    break 'send Err(code);
                }
            };
            let owner = unsafe { live::raw::vacant(place.cast::<u8>()) }.insert(plan);
            let sent = if O::STREAM_CHARGE {
                h3.h3_mut()
                    .reply()
                    .send_chunk::<hold::evidence::On>(id.target(), owner)
                    .map(Some)
            } else {
                h3.h3_mut()
                    .reply()
                    .send_chunk::<hold::evidence::Off>(id.target(), owner)
                    .map(|_| None)
            };
            let charge = match sent {
                Ok(charge) => charge,
                Err((error, owner)) if h3.h3().queues.is_pressure(&error) => {
                    drop(owner.into_uninit());
                    unsafe {
                        ptr::addr_of_mut!((*place.cast::<Payload<
                            replies::Plan<Chunk<'d>>, A::Task,
                        >>()).other)
                        .write(task);
                        place
                            .cast::<Entry>()
                            .write(Entry::Chunk((), ()));
                    }
                    drop(entry);
                    self.queue::<true, false>();
                    return !conn.view().is_closing();
                }
                Err((error, owner)) => {
                    let code = failure::response(life, handle, id, error);
                    drop(owner);
                    break 'send Err(code);
                }
            };
            if let Some(charge) = charge {
                use sark_http::owner::{self, cause};
                owners::Projection::new(life).apply(owner::Effect::new(
                    flow,
                    charge,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            unsafe {
                place.write(Entry::Streaming(task));
                held.write(false);
            }
            entry.wake();
            self.idle();
            return !conn.view().is_closing();
        };
        entry.discard();
        for rest in quota {
            *rest += 1;
        }
        drop(task);
        live::raw::finish_response(
            self,
            h3,
            deadline,
            life,
            conn,
            handle,
            now,
            id,
            false,
            outcome,
            cancel,
        )
    }

    pub(in crate::manifold) fn end_stream<O, E, B>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        result: Result<(), frame::ErrorCode>,
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Retain<'d>,
    {
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let task = match unsafe { &mut *place } {
            Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
            _ => return false,
        };
        unsafe { live::raw::stop(place) };
        drop(task);
        let mut cancel = None;
        let outcome = if live::raw::cancelled(
            h3.ingress().cancelled(conn, id.stream_id(), life, handle),
            &mut cancel,
        ) {
            Ok(life::Outcome::Cancelled)
        } else {
            match result {
                Err(code) => Err(code),
                Ok(()) => match h3.h3_mut().reply().finish(id.target()) {
                    Ok(charge) => {
                        use sark_http::owner::{self, cause};
                        owners::Projection::new(life).apply(owner::Effect::new(
                            exchange::Id::new(handle, id.stream_id()),
                            charge,
                            owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                        ));
                        Ok(life::Outcome::Completed)
                    }
                    Err(error) if h3.h3().queues.is_pressure(&error) => {
                        unsafe { place.write(Entry::Finishing) };
                        self.queue::<true, false>();
                        return !conn.view().is_closing();
                    }
                    Err(error) => Err(failure::response(life, handle, id, error)),
                },
            }
        };
        live::raw::finish_response(
            self,
            h3,
            deadline,
            life,
            conn,
            handle,
            now,
            id,
            false,
            outcome,
            cancel,
        )
    }
}

// SAFETY: the retained map loan owns the current row and every linked neighbor;
// its two chain roots only contain initialized rows from that same map.
unsafe impl<
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> depot::raw::Hooks for Occupied<'_, 'd, A, M, ID>
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = entry::Live::project_raw(live);
        unsafe { &*ptr::addr_of!((*slot).ready) }
    }
}

use slots::Slot;
