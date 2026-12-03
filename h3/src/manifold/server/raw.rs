use crate::{
    conn,
    conn::io::{replies, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        self, Phase,
        encoder::{Encoder, Pending},
        owners::Projection,
        requests::{
            self, Error, Push, Tag,
            duplex::{Response, State},
            exchange::{Reset, Stop, Termination},
        },
        server::{
            self, deadline,
            deadline::state,
            failure, rotation, session,
            session::finish,
            startup,
            task::ingress::head::{
                self, InputWork,
                Outcome::{Close, Done, Reject},
            },
        },
    },
};
use dope::core::{
    driver::{
        route,
        schedule::{clock, clock::timer::Timer, ready},
    },
    executor::task::{
        context::wake::RootWaker,
        storage::{
            fixed::schedule::{self, queue, selected},
            scope::Scope,
        },
    },
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::{
    alloc,
    buffer::{
        hold::evidence::{Off, On},
        resident, segments, storage, write,
    },
    depot::{
        self,
        arena::{
            hash,
            hash::{
                errors,
                runtime::{
                    self, Map,
                    entry::{self, Live},
                },
            },
            slab::key,
        },
        index::Initialized,
        queue::links::{self, Hook},
    },
    mem::{self, Rejected, Return, slot},
};
use sark_core::{
    body::{
        self,
        admit::{self, Start},
        credit::{self, Discard},
        flow,
    },
    deadline::timeline::Transition,
    decode::incoming::{self, Incoming as _},
    duplex::{
        self, Construct, Session,
        input::{self, Buffer, Feed, PushError, Take, Work},
        machine::{After, End, Transaction, Violation},
    },
    life::{self, Event, Outcome, audit::Snapshot, exchange},
    manifold::{
        Invoke, Route,
        stream::Boundary,
        task,
        task::response::{self, State::Complete},
    },
    request,
    route::{Own, Project, Schema},
};
use sark_http::{
    field::metadata::{
        block,
        section::{rules, storage::Bytes},
    },
    owner::{Change, Effect, cause::Acquire},
    payload::response::{Method, dispatch, dispatch::chunk::Chunk, status::Code},
    request::Id,
};
use std::{
    convert::Infallible,
    fmt::Debug,
    marker::PhantomData,
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = (), B = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Streaming(T),
    Initial(R, T),
    Chunk(B, T),
    Finishing,
    Response(R),
    Closing(R),
    Stopped,
}

const _: [(); 1] = [(); size_of::<Entry>()];
const _: [(); 1] = [(); align_of::<Entry>()];

impl<I, C, D, T, R, B> Entry<I, C, D, T, R, B> {
    pub(in crate::manifold) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_)
            | Self::Streaming(_)
            | Self::Initial(..)
            | Self::Chunk(..)
            | Self::Finishing => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }
}

pub(in crate::manifold) struct Slot<
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    identity: requests::Identity,
    finished: bool,
    method: Method,
    queue: Queue,
    pub(in crate::manifold) entry:
        Entry<A::Incoming, Code, State<'d, A::Duplex>, A::Task, Pending<'d, M>, Plan<Chunk<'d>>>,
    ready: links::Hook,
}

impl<'d, A: head::Application<'d, ID>, M: release::Mode, const ID: u8> Slot<'d, A, M, ID> {
    fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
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
struct Payload<T, U = ()> {
    tag: u8,
    value: T,
    other: U,
}

pub(in crate::manifold) struct Entries<
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    slots: runtime::Map<Slot<'d, A, M, ID>, Tag>,
    ready: links::raw::Chain,
    blocked: links::raw::Chain,
}

impl<'d, A: head::Application<'d, ID>, M: release::Mode, const ID: u8> Entries<'d, A, M, ID> {
    fn try_new(plan: hash::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: Map::try_new(plan)?,
            ready: links::raw::Chain::new(),
            blocked: links::raw::Chain::new(),
        })
    }

    pub(in crate::manifold) fn insert(
        &mut self,
        owner: requests::Identity,
        entry: Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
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
        let stream = owner.stream_id();
        let vacant = self
            .slots
            .try_vacant(stream.number(), |slot| slot.identity.stream_id() == stream)?;
        let value = Slot::new(owner, vacant.index(), Entry::Reserved);
        let entry = vacant.insert(value);
        Ok(Reserved {
            entry: Occupied {
                entry,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            },
        })
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: requests::Identity,
        index: u32,
        finished: bool,
    ) -> Option<requests::Id> {
        use requests::Id;
        let mut entry = self.slots.entry_at(index as usize)?;
        if entry.get().identity != owner {
            return None;
        }
        if finished {
            entry.get_mut().finished = true;
        }
        Some(Id::from_entry(owner, entry.key()))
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
    ) -> Result<Occupied<'_, 'd, A, M, ID>, Error> {
        let entry = self.slots.entry(id.entry()).map_err(Error::Lookup)?;
        if entry.get().identity != id.identity() {
            return Err(Error::Identity);
        }
        Ok(Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    fn front<const WAIT: bool>(&mut self) -> Option<Occupied<'_, 'd, A, M, ID>> {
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
    fn drain<C: Copy, O, G: credit::Origin>(
        mut self,
        ledger: &mut credit::raw::Ledger<'_, G>,
        mut app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Residual
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        use requests::Id;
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
                    unsafe { stop(place) };
                    <A::Incoming>::release(unsafe { loan.into_slot() })
                }
                Entry::Duplex(state) => {
                    drop(unsafe { take_slot(place, state) });
                    None
                }
                Entry::Active(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                    None
                }
                Entry::Streaming(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    None
                }
                Entry::Initial(response, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let response = unsafe { take_slot(place, response) };
                    A::cancel(app.as_mut(), task);
                    drop(response);
                    None
                }
                Entry::Chunk(chunk, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                    None
                }
                Entry::Finishing => None,
                Entry::Response(response) | Entry::Closing(response) => {
                    drop(unsafe { take_slot(place, response) });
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
struct Residual {
    entries: usize,
    ready: usize,
}

pub(in crate::manifold) struct Occupied<
    'a,
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold) entry: entry::Live<'a, Slot<'d, A, M, ID>, Tag, entry::Occupied>,
    ready: &'a mut links::raw::Chain,
    blocked: &'a mut links::raw::Chain,
}

impl<'a, 'd, A: head::Application<'d, ID>, M: release::Mode, const ID: u8>
    Occupied<'a, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        Id::from_entry(self.entry.get().identity, self.entry.key())
    }

    pub(in crate::manifold) fn phase(&self) -> Phase {
        self.entry.get().entry.phase()
    }

    pub(in crate::manifold) fn reserve(self) -> Result<Reserved<'a, 'd, A, M, ID>, Phase> {
        match &self.entry.get().entry {
            Entry::Reserved => Ok(Reserved { entry: self }),
            entry => Err(entry.phase()),
        }
    }

    fn idle(&mut self) {
        let index = self.entry.slot_index();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        match unsafe { ptr::addr_of!((*slot).queue).read() } {
            Queue::Ready => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.ready, index) }.idle();
            }
            Queue::Blocked => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.blocked, index) }.idle();
            }
            Queue::Idle => return,
        }
        unsafe { ptr::addr_of_mut!((*slot).queue).write(Queue::Idle) };
    }

    fn queue<const WAIT: bool, const ROTATE: bool>(mut self) {
        let next = if WAIT { Queue::Blocked } else { Queue::Ready };
        let index = self.entry.slot_index();
        let target = if WAIT { &*self.blocked } else { &*self.ready };
        let current = self.entry.get().queue;
        if current == next {
            if ROTATE {
                unsafe { target.rotate(&self, index, &self.entry.get().ready, false) };
            }
            return;
        }
        unsafe {
            match current {
                Queue::Ready => {
                    let detached = depot::raw::Hooks::chain_unlink(&self, self.ready, index);
                    depot::raw::Hooks::push(&self, detached, target);
                }
                Queue::Blocked => {
                    let detached = depot::raw::Hooks::chain_unlink(&self, self.blocked, index);
                    depot::raw::Hooks::push(&self, detached, target);
                }
                Queue::Idle => depot::raw::Hooks::chain_push(&self, target, index),
            }
        }
        self.entry.get_mut().queue = next;
    }

    fn wake_if_idle(self) {
        if self.entry.get().queue == Queue::Idle {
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
        field: *mut State<'d, A::Duplex>,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut D,
        sink: &mut L,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        use crate::conn::io::Resume;
        use life::exchange::Id;
        use sark_core::life::owners::Projection;

        let id = self.id();
        let mut live = self;
        let stream = id.stream_id();
        let target = id.target();
        let flow = Id::new(handle, stream);
        let state = unsafe { &mut *field };
        if matches!(state.response, Response::Pending) {
            let commit = match h3.h3_mut().reply().prepare(target, {
                use sark_http::field::Response;
                Response::new(Code::OK, [])
            }) {
                Ok(head) => head.commit(None, Boundary::More),
                Err(error) => Err(error),
            };
            match commit {
                Ok(charge) => {
                    state.response = Response::Sent;
                    sink.observe(Event::ResponseCommitted {
                        exchange: flow,
                        body_bytes: 0,
                        charge,
                        linked: Default::default(),
                    });
                }
                Err(error) if h3.h3().queues.is_pressure(&error) => {
                    drop(error);
                    live.queue::<true, false>();
                    return ControlFlow::Continue(());
                }
                Err(error) => {
                    live.entry.get_mut().entry = Entry::Stopped;
                    live.remove();
                    use failure::Event;
                    sink.failure(Event::Response {
                        conn: handle,
                        stream,
                        error: &error,
                    });
                    let code = error.code::<false>();
                    drop(error);
                    return finish::duplex(Err(code), h3, deadline, sink, quic, handle, now, id);
                }
            }
        }

        let mut bytes = [];
        let mut output = write::raw::Slice::new(&mut bytes);
        let (prepared, feed) = state.input.prepare(output.stage(), &mut Vec::new());
        let step = match prepared {
            Ok(None) => Transaction::Idle,
            Err(error) => Transaction::Violation(error),
            Ok(Some(mut emission)) => {
                let end = emission.end();
                if emission.output().is_none() {
                    match end {
                        End::Open => Transaction::Committed {
                            receipt: (),
                            after: emission.commit(),
                        },
                        End::FinishOutput | End::FinishSession => {
                            match h3.h3_mut().reply().finish(target) {
                                Ok(charge) => {
                                    Projection::new(sink).apply(Effect::new(
                                        flow,
                                        charge,
                                        Change::StagingAcquired(Acquire::StreamChunk),
                                    ));
                                    Transaction::Committed {
                                        receipt: (),
                                        after: emission.commit(),
                                    }
                                }
                                Err(error) if h3.h3().queues.is_pressure(&error) => {
                                    emission.pending(())
                                }
                                Err(error) => Transaction::Rejected(emission.reject(error)),
                            }
                        }
                    }
                } else {
                    let boundary = match end {
                        End::Open => Boundary::More,
                        End::FinishOutput | End::FinishSession => Boundary::End,
                    };
                    let write = h3
                        .h3_mut()
                        .reply()
                        .send(target, emission.output(), boundary);
                    match write {
                        Ok(charge) => {
                            Projection::new(sink).apply(Effect::new(
                                flow,
                                charge,
                                Change::StagingAcquired(Acquire::StreamChunk),
                            ));
                            Transaction::Committed {
                                receipt: (),
                                after: emission.commit(),
                            }
                        }
                        Err((error, _)) => {
                            if h3.h3().queues.is_pressure(&error) {
                                emission.pending(())
                            } else {
                                Transaction::Rejected(emission.reject(error))
                            }
                        }
                    }
                }
            }
        };
        let resume = match (&step, &feed) {
            (
                Transaction::Pending { .. }
                | Transaction::Committed {
                    after: After::Idle | After::Turn,
                    ..
                },
                Feed::Consumed(_),
            ) => Resume::Ready,
            _ => Resume::Idle,
        };
        if let Feed::Consumed(bytes) = feed
            && let Err(error) = h3.ingress().release(quic, stream, bytes)
        {
            manifold::close_connection_scoped(quic, error.code());
            drop(error);
            drop(step);
            live.idle();
            return ControlFlow::Break(());
        }
        if matches!(resume, Resume::Ready)
            && let Err(error) = h3.ingress().resume(quic, stream)
        {
            manifold::close_connection_scoped(quic, error.code());
            drop(error);
            drop(step);
            live.idle();
            return ControlFlow::Break(());
        }
        match step {
            Transaction::Idle => {
                match state.input.work() {
                    Work::Idle => live.idle(),
                    Work::Ready => live.queue::<false, true>(),
                }
                ControlFlow::Break(())
            }
            Transaction::Pending { .. } => {
                live.queue::<true, false>();
                ControlFlow::Continue(())
            }
            Transaction::Rejected(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                use failure::Event;
                sink.failure(Event::Response {
                    conn: handle,
                    stream,
                    error: &error,
                });
                let code = error.code::<false>();
                drop(error);
                finish::duplex(Err(code), h3, deadline, sink, quic, handle, now, id)
            }
            Transaction::Violation(error) => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                let code = match error {
                    Violation::OutputAfterFinish | Violation::PrefixPending => ErrorCode::Internal,
                };
                finish::duplex(Err(code), h3, deadline, sink, quic, handle, now, id)
            }
            Transaction::Committed {
                after: After::Finished,
                ..
            } => {
                live.entry.get_mut().entry = Entry::Stopped;
                live.remove();
                finish::duplex(Ok(()), h3, deadline, sink, quic, handle, now, id)
            }
            Transaction::Committed {
                after: After::Turn, ..
            } => {
                live.queue::<false, true>();
                ControlFlow::Continue(())
            }
            Transaction::Committed {
                after: After::Idle, ..
            } => {
                match state.input.work() {
                    Work::Idle => live.idle(),
                    Work::Ready => live.queue::<false, true>(),
                }
                ControlFlow::Continue(())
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
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        A: 'a,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let slot = ptr::from_mut(self.entry.get_mut());
        let live = self;
        account.scope(|mut ledger| {
            let input = unsafe { ledger.bind_mut(&mut *field) };
            unsafe { stop(ptr::addr_of_mut!((*slot).entry)) };
            let input = unsafe { input.into_slot() };
            let root = Input {
                live,
                slot,
                origin: PhantomData,
            };
            A::poll_input(router, root, input, &mut ledger, native, budget, parent)
        })
    }

    pub(in crate::manifold) fn reply_fixed<D, V, O, E, B>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        request: Id<'d>,
        value: V,
    ) -> ControlFlow<()>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Retain<'d>,
        V: dispatch::Response<'d, 'd, D, Infallible>,
    {
        use life::exchange::Id;
        let id = self.id();
        let place = ptr::from_mut(self.entry.get_mut());
        let slot = self;
        let entry = unsafe { ptr::addr_of_mut!((*place).entry) };
        let flow = Id::new(handle, id.stream_id());
        let mut cancel = None;
        let closing;
        let prepared = 'prepare: {
            match unsafe { &mut *entry } {
                Entry::Active(task) => {
                    closing = false;
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(entry) };
                    drop(task);
                    life.observe(Event::TaskPollReady(flow));
                    if cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        break 'prepare Ok(ControlFlow::Continue(Outcome::Cancelled));
                    }
                    if let Err(error) = E::transition(deadline, id, Transition::ResponseReady, now)
                    {
                        break 'prepare Err(error.code());
                    }
                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(),
                        id.target(),
                        method,
                        owner,
                        Complete(Outcome::Completed),
                    );
                    let reply = match writer.consume::<D, V, ()>(request, value, ()) {
                        Ok((reply, ())) => reply,
                        Err(error) => {
                            break 'prepare Err(failure::response(life, handle, id, error));
                        }
                    };
                    Ok(ControlFlow::Break(reply))
                }
                current @ (Entry::Response(_) | Entry::Closing(_)) => {
                    closing = matches!(current, Entry::Closing(_));
                    unsafe { stop(entry) };
                    let owner =
                        unsafe { vacant::<Pending<'d, M>>(entry.cast::<u8>()).assume_init() };
                    drop(value);
                    Pending::discard(owner, h3.h3_mut(), id);
                    Err(ErrorCode::Internal)
                }
                Entry::Responding(code) => {
                    let code = *code;
                    closing = true;
                    unsafe { stop(entry) };
                    drop(value);
                    if cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        break 'prepare Ok(ControlFlow::Continue(Outcome::Cancelled));
                    }
                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    status(owner, h3.h3_mut(), id, method, code, life, handle)
                        .map(ControlFlow::Break)
                }
                _ => return ControlFlow::Break(()),
            }
        };
        unsafe {
            slot.send_reply(
                entry.cast(),
                id,
                prepared,
                closing,
                cancel,
                head::Head {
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
        prepared: Result<ControlFlow<slot::Occupied<'pending, Pending<'d, M>>, Outcome>, ErrorCode>,
        closing: bool,
        cancel: Option<manifold::Error>,
        native: head::Head<'_, '_, 'd, A::Plan, L, E, B, ID>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Recv,
    {
        let outcome = match prepared {
            Ok(ControlFlow::Break(owner)) => match send(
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
                    return if native.conn.view().is_closing() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    };
                }
                Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
                Ok(ControlFlow::Continue(response::State::Streaming)) => Err(ErrorCode::Internal),
                Err(code) => Err(code),
            },
            Ok(ControlFlow::Continue(outcome)) => Ok(outcome),
            Err(code) => Err(code),
        };
        finish(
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
    /// Root retains the final pending field and its stopped tag; entry owns the initialized Body.
    pub(in crate::manifold) unsafe fn stream<'plane, T, S, L, D, B, const N: usize>(
        mut self,
        root: *mut Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
        id: requests::Id,
        owner: slot::Occupied<'_, Pending<'d, M>>,
        task: A::Task,
        mut entry: schedule::Entry<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
            T,
        >,
        quota: [&mut u32; N],
        cancel: Option<manifold::Error>,
        native: head::Head<'_, '_, 'd, A::Plan, L, D, B, ID>,
    ) -> ControlFlow<()>
    where
        T: selected::Variant<A::Queued, Value = task::Body<T, S>>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let outcome = match send(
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
                    ptr::addr_of_mut!((*root.cast::<Payload<Pending<'d, M>, A::Task>>()).other)
                        .write(task);
                    root.cast::<Entry>().write(Entry::Initial((), ()));
                }
                drop(entry);
                self.queue::<true, false>();
                return if native.conn.view().is_closing() {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                };
            }
            Ok(ControlFlow::Continue(response::State::Streaming)) => {
                entry.value().clear_held();
                unsafe { root.write(Entry::Streaming(task)) };
                entry.wake();
                self.idle();
                return if native.conn.view().is_closing() {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                };
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Err(code) => Err(code),
        };
        task::cancel(entry, quota);
        drop(task);
        finish(
            self,
            native.h3,
            native.deadline,
            native.life,
            native.conn,
            native.handle,
            native.now,
            id,
            false,
            outcome,
            cancel,
        )
    }

    pub(in crate::manifold) fn reply_stream<'plane, D, V, O, E, B, Tag: Copy, const N: usize>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        request: Id<'d>,
        value: V,
        mut entry: selected::Vacant<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            selected::Attached<'plane, 'd, server::Handle<'d, ID>>,
        >,
        body_tag: Tag,
        quota: [&mut u32; N],
    ) -> ControlFlow<()>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Retain<'d>,
        V: dispatch::Response<'d, 'd, D, Infallible>,
        Tag: selected::Variant<A::Queued, Value = task::Body<Tag, V::Stream>>,
    {
        use life::exchange::Id;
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
                drop(entry);
                for rest in quota {
                    *rest += 1;
                }
                return ControlFlow::Break(());
            }
        };
        unsafe { stop(root) };
        let flow = Id::new(handle, id.stream_id());
        let mut cancel = None;
        life.observe(Event::TaskPollReady(flow));
        if cancelled(
            h3.ingress().cancelled(conn, id.stream_id(), life, handle),
            &mut cancel,
        )
        .is_break()
        {
            drop(value);
            drop(entry);
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            return finish(
                self,
                h3,
                deadline,
                life,
                conn,
                handle,
                now,
                id,
                false,
                Ok(Outcome::Cancelled),
                cancel,
            );
        }
        if let Err(error) = E::transition(deadline, id, Transition::ResponseReady, now) {
            drop(value);
            drop(entry);
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            return finish(
                self,
                h3,
                deadline,
                life,
                conn,
                handle,
                now,
                id,
                false,
                Err(error.code()),
                cancel,
            );
        }
        let method = unsafe { ptr::addr_of!((*place).method).read() };
        let owner = unsafe { vacant(root.cast::<u8>()) };
        let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
            h3.h3_mut(),
            id.target(),
            method,
            owner,
            Complete(Outcome::Completed),
        );
        let error = 'failed: {
            let reply;
            let source;
            {
                match writer.consume::<D, V, _>(request, value, (entry.borrow::<Tag>(), body_tag)) {
                    Ok(output) => (reply, source) = output,
                    Err(error) => break 'failed error,
                }
            }
            let owner = reply;
            'no_stream: {
                {
                    let source = source;
                    match source {
                        Some(source) => drop(source.into_uninit()),
                        None => break 'no_stream,
                    }
                }
                let entry = unsafe { entry.assume_init::<Tag>() };
                return unsafe {
                    self.stream(
                        root,
                        id,
                        owner,
                        task,
                        entry,
                        quota,
                        cancel,
                        head::Head {
                            h3,
                            deadline,
                            life,
                            conn,
                            handle,
                            now,
                        },
                    )
                };
            }
            drop(entry);
            for rest in quota {
                *rest += 1;
            }
            drop(task);
            return unsafe {
                self.send_reply(
                    root.cast(),
                    id,
                    Ok(ControlFlow::Break(owner)),
                    false,
                    cancel,
                    head::Head {
                        h3,
                        deadline,
                        life,
                        conn,
                        handle,
                        now,
                    },
                )
            };
        };
        let code = failure::response(life, handle, id, error);
        drop(entry);
        for rest in quota {
            *rest += 1;
        }
        drop(task);
        finish(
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
        )
    }

    pub(in crate::manifold) fn reply_chunk<'plane, S, Case, O, E, B, const N: usize>(
        mut self,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
        item: Chunk<'d>,
        mut entry: schedule::Entry<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
            Case,
        >,
        quota: [&mut u32; N],
    ) -> ControlFlow<()>
    where
        Case: Copy + selected::Variant<A::Queued, Value = task::Body<Case, S>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Retain<'d>,
    {
        use life::exchange::Id;
        use sark_core::life::owners::Projection;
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
                return ControlFlow::Break(());
            }
        };
        unsafe { stop(place) };
        let flow = Id::new(handle, id.stream_id());
        let mut cancel = None;
        let outcome = 'send: {
            if cancelled(
                h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                &mut cancel,
            )
            .is_break()
            {
                break 'send Ok(Outcome::Cancelled);
            }
            let plan = match replies::try_data(item) {
                Ok(plan) => plan,
                Err((error, item)) => {
                    let code = failure::response(life, handle, id, error);
                    drop(item);
                    break 'send Err(code);
                }
            };
            let owner = unsafe { vacant(place.cast::<u8>()) }.insert(plan);
            let sent = if O::STREAM_CHARGE {
                h3.h3_mut()
                    .reply()
                    .send_with::<On, _>(id.target(), (owner, Boundary::More))
                    .map(Some)
            } else {
                h3.h3_mut()
                    .reply()
                    .send_with::<Off, _>(id.target(), (owner, Boundary::More))
                    .map(|_| None)
            };
            let charge = match sent {
                Ok(charge) => charge,
                Err((error, (owner, _))) if h3.h3().queues.is_pressure(&error) => {
                    drop(owner.into_uninit());
                    unsafe {
                        ptr::addr_of_mut!(
                            (*place.cast::<Payload<Plan<Chunk<'d>>, A::Task>>()).other
                        )
                        .write(task);
                        place.cast::<Entry>().write(Entry::Chunk((), ()));
                    }
                    drop(entry);
                    self.queue::<true, false>();
                    return if conn.view().is_closing() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    };
                }
                Err((error, (owner, _))) => {
                    let code = failure::response(life, handle, id, error);
                    drop(owner);
                    break 'send Err(code);
                }
            };
            if let Some([charge]) = charge {
                Projection::new(life).apply(Effect::new(
                    flow,
                    charge,
                    Change::StagingAcquired(Acquire::StreamChunk),
                ));
            }
            unsafe { place.write(Entry::Streaming(task)) };
            entry.value().clear_held();
            entry.wake();
            self.idle();
            return if conn.view().is_closing() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            };
        };
        entry.discard();
        for rest in quota {
            *rest += 1;
        }
        drop(task);
        finish(
            self, h3, deadline, life, conn, handle, now, id, false, outcome, cancel,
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
        result: Result<(), ErrorCode>,
    ) -> ControlFlow<()>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Retain<'d>,
    {
        use life::exchange::Id;
        use sark_core::life::owners::Projection;
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let task = match unsafe { &mut *place } {
            Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
            _ => return ControlFlow::Break(()),
        };
        unsafe { stop(place) };
        drop(task);
        let mut cancel = None;
        let outcome = if cancelled(
            h3.ingress().cancelled(conn, id.stream_id(), life, handle),
            &mut cancel,
        )
        .is_break()
        {
            Ok(Outcome::Cancelled)
        } else {
            match result {
                Err(code) => Err(code),
                Ok(()) => match h3.h3_mut().reply().finish(id.target()) {
                    Ok(charge) => {
                        Projection::new(life).apply(Effect::new(
                            Id::new(handle, id.stream_id()),
                            charge,
                            Change::StagingAcquired(Acquire::StreamChunk),
                        ));
                        Ok(Outcome::Completed)
                    }
                    Err(error) if h3.h3().queues.is_pressure(&error) => {
                        unsafe { place.write(Entry::Finishing) };
                        self.queue::<true, false>();
                        return if conn.view().is_closing() {
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        };
                    }
                    Err(error) => Err(failure::response(life, handle, id, error)),
                },
            }
        };
        finish(
            self, h3, deadline, life, conn, handle, now, id, false, outcome, cancel,
        )
    }
}

unsafe impl<'d, A: head::Application<'d, ID>, M: release::Mode, const ID: u8> depot::raw::Hooks
    for Occupied<'_, 'd, A, M, ID>
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        unsafe { &*ptr::addr_of!((*slot).ready) }
    }
}

unsafe impl<'a, 'd, A: head::Application<'d, ID>, M: release::Mode, const ID: u8> credit::raw::Bind
    for Occupied<'a, 'd, A, M, ID>
{
    type Origin = credit::raw::Stored;
    type Bound<O: credit::Origin> = Credit<'a, 'd, A, M, O, ID>;

    unsafe fn bind<O: credit::Origin>(self, _: O) -> Self::Bound<O> {
        Credit {
            live: self,
            invariant: PhantomData,
        }
    }
}

pub struct Input<
    'a,
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    live: Occupied<'a, 'd, A, M, ID>,
    slot: *mut Slot<'d, A, M, ID>,
    origin: PhantomData<fn(O) -> O>,
}

impl<'a, 'd, A: head::Application<'d, ID>, M: release::Mode, O: credit::Origin, const ID: u8>
    Input<'a, 'd, A, M, O, ID>
{
    pub fn id(&self) -> requests::Id {
        use requests::Id;
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        Id::from_entry(identity, self.live.entry.key())
    }

    pub fn open_duplex<'scope, 'env, R, S, Q, L, D, B, const FAMILY: usize>(
        self,
        vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        segments: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> head::Outcome
    where
        'd: 'env,
        R: duplex::Route<'env, S, Request = Q>,
        R::Session: Session<'d>,
        Q: Schema
            + for<'value, 'frame> Project<
                'd,
                &'value mut <<Q as Schema>::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
                Infallible,
            >,
        Q::Body: flow::raw::Buffer<'d>,
        A: Construct<R::Session, FAMILY, Output = A::Duplex>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use segments::Error::Retain;
        if matches!(length, Some(1..)) {
            drop(head);
            return self
                .vacant(vacant.into_vacant())
                .status(Code::BAD_REQUEST, &mut native);
        }
        let session = {
            let view = <Q::Head as request::Projection<Q>>::borrow(&head);
            let origin = [];
            let mut input: <Q::Body as flow::raw::Buffer<'d>>::Ready<'_> =
                <Q::Body as flow::raw::Buffer<'d>>::empty_at(&origin);
            match <Q as Project<
                'd,
                &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                Infallible,
            >>::try_view::<&[u8]>(&view, &mut input)
            {
                Ok(view) => Ok(R::open::<
                    &[u8],
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >(view, app)),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >>::reject(error)),
            }
        };
        drop(head);
        match session {
            Ok(session) => {
                let session = <A as Construct<R::Session, FAMILY>>::construct(session);
                let buffer = match segments.try_hold() {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        drop(session);
                        self.vacant(vacant.into_vacant()).reserve();
                        let error = Error::Segments(Retain(error));
                        native.life.diagnostic(&error);
                        return Reject(error.code());
                    }
                };
                let mut state = {
                    use input::State;
                    State::open(session, Buf::new(buffer))
                };
                let finished = match boundary {
                    Boundary::More => Ok(()),
                    Boundary::End => state.finish(),
                };
                let mut selected = self.vacant(vacant.into_vacant()).live;
                selected.entry.get_mut().entry = Entry::Duplex(State {
                    input: state,
                    response: Response::Pending,
                });
                selected.queue::<false, false>();
                match finished {
                    Ok(()) => Done,
                    Err(error) => {
                        let error = Error::Duplex(error);
                        native.life.diagnostic(&error);
                        Reject(error.code())
                    }
                }
            }
            Err(error) => self
                .vacant(vacant.into_vacant())
                .status(error.status(), &mut native),
        }
    }

    /// # Safety
    /// Both tags name the admitted full products in this incoming root.
    pub unsafe fn open_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: Start,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        [open, ready]: [T; 2],
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> head::Outcome
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let pointer = input.as_mut_ptr().cast::<A::Incoming>();
        match unsafe {
            incoming::raw::Buffered::<
                T,
                <Q::Head as request::Projection<Q>>::Data<Bytes>,
                flow::raw::Receiver<'d, Q::Body, (), Infallible>,
            >::start(input, start)
        } {
            ControlFlow::Continue(body) => {
                let place = pointer
                    .cast::<incoming::raw::Buffered<
                        T,
                        <Q::Head as request::Projection<Q>>::Data<Bytes>,
                        flow::raw::Receiver<'d, Q::Body, (), Infallible>,
                    >>()
                    .as_ptr();
                // SAFETY: the body is initialized and these fields are disjoint in the admitted root.
                unsafe {
                    ptr::addr_of_mut!((*place).head).write(head);
                    ptr::addr_of_mut!((*place).tag).write(open);
                }
                let input = unsafe { body.project(pointer) };
                let _ = self.wait(input, InputWork::NeedInput);
                Done
            }
            ControlFlow::Break(body) => {
                if STREAM {
                    let place = pointer
                        .cast::<incoming::raw::Buffered<
                            T,
                            <Q::Head as request::Projection<Q>>::Data<Bytes>,
                            flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
                        >>()
                        .as_ptr();
                    // SAFETY: the complete Buffered layout was admitted before initialization.
                    unsafe {
                        ptr::addr_of_mut!((*place).head).write(head);
                        ptr::addr_of_mut!((*place).tag).write(ready);
                    }
                    let input = unsafe { body.project(pointer) };
                    let _ = self.wait(input, InputWork::PollRequired);
                    Done
                } else {
                    unsafe {
                        self.respond::<true, R, S, Q, L, D, B>(body, head, app, ledger, native)
                    }
                }
            }
        }
    }

    /// # Safety
    /// The selected fields and tags belong to this exact generated task receiver.
    pub unsafe fn push_task<'scope, C: flow::raw::Codec<'d> + 'a, T: Copy, H, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) -> Option<InputWork>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use flow::PushError;
        let pointer = input.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            H,
            flow::raw::Receiver<'d, C, (), Infallible>,
            Id<'d>,
        >>();
        let result = {
            let mut event = native.life.body({
                use life::exchange::Id;
                Id::new(native.handle, self.id().stream_id())
            });
            let root = native.h3.h3.ingress.segments.get();
            unsafe {
                flow::raw::Receiver::join(
                    &mut incoming::raw::Buffered::body(input.reborrow().project(pointer)),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    total,
                )
            }
        };
        match result {
            Ok(()) => {
                let input = match boundary {
                    Boundary::More => input,
                    Boundary::End => {
                        let mut input = input.into_uninit();
                        if let Err(error) = unsafe {
                            incoming::raw::Buffered::<
                                T,
                                H,
                                flow::raw::Receiver<'d, C, (), Infallible>,
                                Id<'d>,
                            >::close(&mut input, tag)
                        } {
                            let input = unsafe { input.assume_init() };
                            let code = ErrorCode::from(&error);
                            self.push_error(input, ledger, native, error, code);
                            return None;
                        }
                        unsafe { input.assume_init() }
                    }
                };
                Some(self.received(input, InputWork::PollRequired))
            }
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                self.push_error(input, ledger, native, error, code);
                None
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(C::reject_join(error.error()));
                self.push_error(input, ledger, native, error, code);
                None
            }
        }
    }

    /// # Safety
    /// The body pointer selects this exact generated buffered receiver.
    pub unsafe fn push_buffer<'scope, C: flow::raw::Buffer<'d>, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: NonNull<flow::raw::Receiver<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        request: credit::Limits,
        total: credit::Limits,
    ) -> Option<InputWork>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use flow::PushError;
        use life::exchange::Id;
        let result = {
            let mut event = native
                .life
                .body(Id::new(native.handle, self.id().stream_id()));
            let root = native.h3.h3.ingress.segments.get();
            unsafe {
                flow::raw::Receiver::join(
                    &mut input.reborrow().project(body),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    total,
                )
            }
        };
        match result {
            Ok(()) => Some(self.received(input, InputWork::NeedInput)),
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                self.push_error(input, ledger, native, error, code);
                None
            }
            Err(PushError::Codec(error)) => {
                let code =
                    ErrorCode::from(<C as flow::raw::Buffer<'d>>::reject_join(error.error()));
                self.push_error(input, ledger, native, error, code);
                None
            }
        }
    }

    /// # Safety
    /// The product is this root's initialized Ready variant and uses the supplied task scope.
    pub unsafe fn stream<'scope, 'brand, 'tasks, R, S, Q, T: Copy, Case, L, D, B, const N: usize>(
        self,
        input: credit::raw::Loan<
            slot::Occupied<
                'a,
                incoming::raw::Buffered<
                    T,
                    <Q::Head as request::Projection<Q>>::Data<Bytes>,
                    flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
                >,
            >,
            O,
        >,
        app: &S,
        scope: Scope<
            'brand,
            Pin<
                &'tasks mut schedule::Storage<
                    'd,
                    A::Queued,
                    route::KeyTag<ID>,
                    server::Handle<'d, ID>,
                    server::Handle<'d, ID>,
                >,
            >,
        >,
        quota: [&'tasks mut u32; N],
        parent: RootWaker<'d>,
        tag: Case,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        A: head::Application<'d, ID, Task = schedule::Id<'brand, 'd, route::KeyTag<ID>>>,
        Case: selected::Variant<A::Queued, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        use server::Handle;
        use server::task::Streams;
        use task::Error::Admission;
        let storage = Streams {
            scope,
            quota,
            target: Handle::from_request(native.connection(), self.id()),
            parent,
            tag,
        };
        let (head, body) = incoming::raw::Buffered::take(input);
        let body = {
            let mut evidence = native.evidence(&self);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, _>(
            self.id(),
            self.method(),
            body,
            head,
            app,
            storage,
            slot::raw::Vacant::new(&mut output),
        );
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        let response = match response {
            Ok((reply, stored)) => {
                match stored.map_err(|error| ErrorCode::from(Admission(error).rejection())) {
                    Ok(Some((task, entry, quota))) => {
                        let id = self.id();
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskAdmitted(flow));
                        native.life.observe(Event::TaskPollReady(flow));
                        drop(vacant);
                        let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
                        let target = unsafe { self::vacant(place.cast::<u8>()) };
                        let owner = target.insert(reply.into_inner());
                        let mut cancel = None;
                        if cancelled(
                            native.h3.ingress().cancelled(
                                native.conn,
                                id.stream_id(),
                                native.life,
                                native.handle,
                            ),
                            &mut cancel,
                        )
                        .is_break()
                        {
                            let _ = task::cancel(entry, quota);
                            drop(task);
                            Pending::discard(owner, native.h3.h3_mut(), id);
                            let _ = finish(
                                self.live,
                                native.h3,
                                native.deadline,
                                native.life,
                                native.conn,
                                native.handle,
                                native.now,
                                id,
                                false,
                                Ok(Outcome::Cancelled),
                                cancel,
                            );
                            return ControlFlow::Break(());
                        }
                        unsafe {
                            let _ = self
                                .live
                                .stream(place, id, owner, task, entry, quota, cancel, native);
                        }
                        return ControlFlow::Break(());
                    }
                    Ok(None) => Ok(reply),
                    Err(code) => {
                        native.h3.h3_mut().reply().discard(self.id().target());
                        drop(reply);
                        Err(Ok(code))
                    }
                }
            }
            Err(error) => Err(error),
        };
        self.vacant(vacant).response(response, native);
        ControlFlow::Break(())
    }

    /// # Safety
    /// Body is the initialized buffered field of this root, and head belongs to the same request.
    pub unsafe fn respond<'scope, const INITIAL: bool, R, S, Q, L, D, B>(
        self,
        body: credit::raw::Loan<
            slot::Occupied<'_, flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>>,
            O,
        >,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> head::Outcome
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let body = {
            let mut evidence = native.evidence(&self);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native
            .dispatch::<R, S, Q, ()>(
                self.id(),
                self.method(),
                body,
                head,
                app,
                (),
                slot::raw::Vacant::new(&mut output),
            )
            .map(|(reply, ())| reply);
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        let selected = self.vacant(vacant);
        if INITIAL {
            match response {
                Ok(reply) => {
                    selected.send::<false, L, D, B>(reply, native);
                    Done
                }
                Err(error) => {
                    let id = selected.live.id();
                    selected.reserve();
                    Reject(native.error(id, error))
                }
            }
        } else {
            selected.response(response, native);
            Done
        }
    }

    /// # Safety
    /// Body points to the selected open field inside this initialized incoming owner.
    pub unsafe fn poll_open<'scope, C: flow::raw::Codec<'d>, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: NonNull<flow::raw::Receiver<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let progress = {
            let mut evidence = native.evidence(&self);
            flow::raw::Codec::poll_open(
                unsafe { input.reborrow().project(body) },
                ledger,
                &mut evidence,
                budget,
            )
        };
        match progress {
            Poll::Pending => ControlFlow::Continue(self.wait(input, InputWork::PollRequired)),
            Poll::Ready(Ok(())) => ControlFlow::Continue(self.wait(input, InputWork::NeedInput)),
            Poll::Ready(Err(error)) => {
                let code = ErrorCode::from(C::reject(&error));
                self.step_error(input, ledger, native, error, code);
                ControlFlow::Break(())
            }
        }
    }

    /// # Safety
    /// The body and fields select this root's initialized task variant.
    pub unsafe fn poll_task<
        'scope,
        'brand,
        'env,
        R,
        T: Copy,
        S,
        F,
        K,
        L,
        D,
        B,
        const ROUTE: usize,
        const N: usize,
    >(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        product: NonNull<
            incoming::raw::Buffered<
                T,
                R::Fields,
                flow::raw::Receiver<'d, R::Codec, (), Infallible, admit::Finished>,
                Id<'d>,
            >,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
        tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Storage<
                    'd,
                    F,
                    route::KeyTag<ID>,
                    server::Handle<'d, ID>,
                    server::Handle<'d, ID>,
                >,
            >,
        >,
        quota: [&mut u32; N],
        maker: &K,
        state: &&'env S,
        timer: &Timer<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: Own<'d, (), Infallible>,
        F: task::Place<'d, A, ROUTE, N>,
        K: Copy + FnOnce((R::Ready, &'env S, Timer<'d>)) -> F::Future,
        A: head::Application<
                'd,
                ID,
                Task = schedule::Id<'brand, 'd, route::KeyTag<ID>>,
                Admission = queue::Error<server::Handle<'d, ID>>,
            >,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use dope::core::driver::schedule::ready::task::owner::Owner;
        use queue::Error::Task;
        use ready::task::Error::Capacity;
        use server::Handle;
        use task::Error::Admission;
        const {
            assert!(N <= 1);
        }
        let mut evidence = native.evidence(&self);
        let part = match flow::raw::Codec::step_closed(
            incoming::raw::Buffered::body(unsafe { input.reborrow().project(product) }),
            ledger,
            &mut evidence,
            budget,
        ) {
            Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(self.wait(input, InputWork::PollRequired));
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                let code = ErrorCode::from(<R::Codec as flow::raw::Codec<'d>>::reject(&error));
                self.step_error(input, ledger, native, error, code);
                return ControlFlow::Break(());
            }
            Poll::Ready(Ok(part)) => part,
        };
        let mut vacant = input.into_uninit();
        let product = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            R::Fields,
            flow::raw::Receiver<'d, R::Codec, (), Infallible, admit::Finished>,
            Id<'d>,
        >>();
        let id = unsafe { ptr::addr_of!((*product.as_ptr()).prefix).read() };
        let request = incoming::raw::Buffered::request::<R, O, _>(
            unsafe { vacant.reborrow().project(product).into_slot() },
            part,
            ledger,
            &mut evidence,
        );
        drop(evidence);
        let target = Handle::from_request(native.connection(), self.id());
        let owner = Owner::from(native.connection());
        if quota.first().is_some_and(|rest| **rest == 0) {
            drop(request);
            let error = Admission(Task(Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
            self.vacant(vacant).rejected(error, native);
            return ControlFlow::Break(());
        }
        let token = {
            let mut scope = tasks.scope();
            let permit = match scope.try_admit(owner, parent.into()) {
                Ok(permit) => permit,
                Err(error) => {
                    drop(request);
                    self.vacant(vacant).rejected(Admission(error), native);
                    return ControlFlow::Break(());
                }
            };
            let (token, queued) =
                permit.start(F::TAG, *maker, (request, *state, *timer), id, target);
            Return::return_item(queued, ());
            for rest in quota {
                *rest -= 1;
            }
            token
        };
        let id = self.id();
        let mut selected = self.vacant(vacant).live;
        selected.entry.get_mut().entry = Entry::Active(token);
        selected.idle();
        native.started(id);
        ControlFlow::Break(())
    }

    pub fn method(&self) -> Method {
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }

    pub fn wait(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, A::Incoming>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        let id = self.id();
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                self.live.idle();
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.queue::<false, true>();
                None
            }
        }
    }

    pub fn received(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        work: InputWork,
    ) -> InputWork {
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        if matches!(work, InputWork::PollRequired) {
            self.live.queue::<false, false>();
        }
        work
    }

    pub fn step_error<'scope, E: Debug, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use body::Error;
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        let code = match released {
            Ok(()) => {
                native.life.diagnostic(&error);
                drop(error);
                code
            }
            Err(release) => {
                native.life.diagnostic(&(error, Error::Credit(release)));
                ErrorCode::Internal
            }
        };
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_error<'scope, E, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let id = self.id();
        drop(error);
        let Some(resident) = native.reject_input(id, code) else {
            drop(input.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*self.slot).entry)
                    .cast::<Entry>()
                    .write(Entry::Incoming(()))
            };
            return;
        };
        let flow = Id::new(native.handle, id.stream_id());
        let result = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        self.live.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(Error::from(error).code()),
        }
    }

    pub fn end_error<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: body::Error,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            native.close(ErrorCode::Internal);
            return;
        }
        let code = ErrorCode::from(&error);
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn vacant(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
    ) -> Credit<'a, 'd, A, M, O, ID> {
        drop(input);
        Credit {
            live: self.live,
            invariant: PhantomData,
        }
    }
}

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    entry: Occupied<'a, 'd, A, M, ID>,
}

impl<'a, 'd, A: head::Application<'d, ID>, M: release::Mode, const ID: u8>
    Reserved<'a, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        let entry = &self.entry.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold) fn admit(&mut self, method: Method) {
        self.entry.entry.get_mut().method = method;
    }

    pub(in crate::manifold) fn discard(self) {
        self.entry.entry.discard();
    }

    pub(in crate::manifold) fn input<O: credit::Origin>(
        self,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (
        Input<'a, 'd, A, M, O, ID>,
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
            Input {
                live,
                slot,
                origin: PhantomData,
            },
            input,
        )
    }
}

/// A selected request slot retaining its exact issuing account identity.
pub struct Credit<
    'a,
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    live: Occupied<'a, 'd, A, M, ID>,
    invariant: PhantomData<fn(O) -> O>,
}

impl<'a, 'd, A: head::Application<'d, ID>, M: release::Mode, O: credit::Origin, const ID: u8>
    Credit<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold) fn reset<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<Reset, Error> {
        let mut selected = self.live;
        let place = ptr::from_mut(&mut selected.entry.get_mut().entry);
        let result = match unsafe { &mut *place } {
            Entry::Incoming(input) => {
                let loan = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                let released = match <A::Incoming>::release(loan) {
                    Some(release) => release.try_abandon(ledger, proof),
                    None => Ok(()),
                };
                released.map(|()| Reset::Cancelled).map_err(Error::from)
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                *entry = Entry::Stopped;
                Ok(Reset::Cancelled)
            }
            Entry::Stopped => Ok(Reset::Missing),
            Entry::Active(_)
            | Entry::Streaming(_)
            | Entry::Initial(..)
            | Entry::Chunk(..)
            | Entry::Finishing
            | Entry::Response(_)
            | Entry::Closing(_) => return Ok(Reset::Missing),
        };
        selected.remove();
        result
    }

    pub(in crate::manifold) fn try_finish<'scope, L, D, B>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        app: &A,
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> Result<Termination, Error>
    where
        A: 'a,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let mut selected = self.live;
        let slot = ptr::from_mut(selected.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Reserved => {
                selected.remove();
                Ok(Termination::Cancelled)
            }
            Entry::Stopped => {
                selected.remove();
                Ok(Termination::Removed)
            }
            Entry::Active(_)
            | Entry::Streaming(_)
            | Entry::Initial(..)
            | Entry::Chunk(..)
            | Entry::Finishing
            | Entry::Response(_)
            | Entry::Closing(_) => Ok(Termination::Retained),
            Entry::Responding(_) => Ok(Termination::InputFinished),
            Entry::Incoming(input) => {
                let input = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let input = unsafe { input.into_slot() };
                let root = Input {
                    live: selected,
                    slot,
                    origin: PhantomData,
                };
                A::finish_input(app, root, input, ledger, native);
                Ok(Termination::InputFinished)
            }
            Entry::Duplex(state) => {
                state.input.finish().map_err(Error::from)?;
                selected.wake_if_idle();
                Ok(Termination::InputFinished)
            }
        }
    }

    pub(in crate::manifold) fn push<'scope, L, D, B>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        input: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) -> Push
    where
        A: 'a,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use body::Error::InputFinished;
        let mut selected = self.live;
        let slot = ptr::from_mut(selected.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Incoming(receiver) => {
                let receiver = unsafe { ledger.bind_mut(receiver) };
                unsafe { stop(place) };
                let receiver = unsafe { receiver.into_slot() };
                let root = Input {
                    live: selected,
                    slot,
                    origin: PhantomData,
                };
                match A::push_input(
                    root, receiver, ledger, native, input, boundary, request, total,
                ) {
                    Some(InputWork::NeedInput) => Push::Consumed,
                    Some(InputWork::PollRequired) => Push::Building,
                    None => Push::Handled,
                }
            }
            Entry::Duplex(state) => match state.input.push(input, boundary) {
                Ok(()) => {
                    selected.wake_if_idle();
                    Push::Queued
                }
                Err(rejected) => {
                    let (input, error) = match rejected {
                        PushError::Finished(input) => (input, Error::Body(InputFinished)),
                        PushError::Buffer(rejected) => rejected.into_parts(),
                        PushError::Finish { input, error } => (input, Error::Duplex(error)),
                    };
                    drop(input);
                    Push::Failed(error)
                }
            },
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => Push::Consumed,
            entry => Push::Inactive {
                phase: entry.phase(),
            },
        }
    }

    pub fn rejected<'scope, L, D, B>(
        self,
        error: task::Error<A::Admission>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.live.id();
        let retained = !self.live.entry.get().finished;
        self.live.stop();
        native.reject_task::<A>(id, retained, error);
    }

    fn send<const CLOSING: bool, L, D, B>(
        mut self,
        reply: slot::Occupied<'_, Pending<'d, M>>,
        native: head::Head<'_, '_, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.live.id();
        let place = ptr::from_mut(&mut self.live.entry.get_mut().entry);
        let target = unsafe { vacant(place.cast::<u8>()) };
        let owner = target.insert(reply.into_inner());
        let mut cancel = None;
        let prepared = if cancelled(
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle),
            &mut cancel,
        )
        .is_break()
        {
            Pending::discard(owner, native.h3.h3_mut(), id);
            Ok(ControlFlow::Continue(Outcome::Cancelled))
        } else {
            Ok(ControlFlow::Break(owner))
        };
        unsafe {
            let _ = self
                .live
                .send_reply(place.cast(), id, prepared, CLOSING, cancel, native);
        }
    }

    pub fn reserve(self) {
        let mut entry = self.live;
        entry.idle();
        entry.entry.get_mut().entry = Entry::Reserved;
    }

    pub fn status<'scope, L, D, B>(
        self,
        code: Code,
        native: &mut head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> head::Outcome
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.live.id();
        let mut selected = self.live;
        selected.entry.get_mut().entry = Entry::Responding(code);
        selected.queue::<false, false>();
        match D::transition(native.deadline, id, Transition::ResponseReady, native.now) {
            Ok(()) => Done,
            Err(error) => Close(error.code()),
        }
    }

    pub fn guarded<'scope, L, D, B>(
        self,
        response: Result<slot::Occupied<'_, Pending<'d, M>>, Result<ErrorCode, conn::Error>>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> head::Outcome
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.live.id();
        let reply = match response {
            Ok(reply) => reply,
            Err(error) => {
                self.reserve();
                return Reject(native.error(id, error));
            }
        };
        if let Err(code) = native.ready(id) {
            native.h3.h3_mut().reply().discard(id.target());
            drop(reply);
            self.reserve();
            return Close(code);
        }
        self.send::<true, L, D, B>(reply, native);
        Done
    }

    pub fn response<'scope, L, D, B>(
        self,
        response: Result<slot::Occupied<'_, Pending<'d, M>>, Result<ErrorCode, conn::Error>>,
        mut native: head::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        match response {
            Ok(reply) => self.send::<false, L, D, B>(reply, native),
            Err(error) => {
                let id = self.live.id();
                self.live.remove();
                let code = native.error(id, error);
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                native.retired(id, false);
            }
        }
    }
}

pub(in crate::manifold) struct Buf<'d> {
    root: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
    key: segments::raw::Key,
}

impl<'d> Buf<'d> {
    pub(in crate::manifold) const fn new(
        root: mem::raw::Owner<
            segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        >,
    ) -> Self {
        Self {
            root,
            key: segments::raw::Key::EMPTY,
        }
    }

    pub(in crate::manifold) fn discard(self) -> usize {
        unsafe { self.root.get().len(&self.key) }
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        unsafe { self.key.clear(self.root.get()) };
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = Option<segments::raw::Data<'d, (), Infallible>>;
    type Error = Error;
    type Receipt = usize;

    fn state(&self) -> Buffer {
        match self.key.is_empty() {
            true => Buffer::Empty,
            false => Buffer::Queued,
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>> {
        let Some(input) = input else { return Ok(()) };
        match unsafe { self.key.try_append::<1, _>(self.root.get(), input) } {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                Err(Rejected::new(Some(input), Error::Segments(error)))
            }
        }
    }

    fn take(&mut self) -> Take<'d, Self::Receipt> {
        let Some(part) = (unsafe { self.key.pop(self.root.get()) }) else {
            return Take::Empty;
        };
        let input = segments::raw::Data::from(part);
        let bytes = input.len().get();
        Take::Item {
            input,
            receipt: bytes,
        }
    }
}

pub(in crate::manifold) struct Book<
    'd,
    A: head::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold) entries: Entries<'d, A, M, ID>,
    pub(in crate::manifold) body_credit: credit::raw::Account,
    request: credit::Limits,
    connection: credit::Limits,
    pub(in crate::manifold) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d, A: head::Application<'d, ID>, M: release::Mode, const ID: u8> Book<'d, A, M, ID> {
    pub(in crate::manifold) fn try_new(plan: &startup::Setup) -> Result<Self, alloc::Error> {
        let cap = plan.chunks.get();
        Ok(Self {
            entries: Entries::try_new(plan.requests)?,
            body_credit: credit::raw::Account::new(),
            request: plan.request,
            connection: plan.connection,
            segments: segments::raw::Header::try_new(segments::Plan {
                segments: cap,
                chains: cap / 2,
            })?,
        })
    }

    /// Exact configured bounds shared by the head and chunk admission paths.
    pub(in crate::manifold) const fn request(&self) -> credit::Limits {
        self.request
    }

    pub(in crate::manifold) fn reset<E: credit::Evidence>(
        &mut self,
        id: requests::Id,
        proof: E,
    ) -> Result<Reset, Error> {
        let live = self.entries.entry(id)?;
        self.body_credit
            .scope(|mut ledger| unsafe { ledger.bind(live) }.reset(&mut ledger, proof))
    }

    pub(in crate::manifold) fn try_finish<'scope, O, D, B>(
        &mut self,
        id: requests::Id,
        app: &A,
        native: head::Head<'_, 'scope, 'd, A::Plan, O, D, B, ID>,
    ) -> Result<Termination, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let live = self.entries.entry(id)?;
        if live.phase() != Phase::Stopped {
            let flow = Id::new(native.handle, id.stream_id());
            native.life.observe(Event::InputFinished(flow));
        }
        self.body_credit
            .scope(|mut ledger| unsafe { ledger.bind(live) }.try_finish(&mut ledger, app, native))
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        self,
        app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Snapshot
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let Self {
            entries,
            body_credit: mut credit,
            ..
        } = self;
        let residual = credit.scope(|mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = credit.retained();
        Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }

    pub(in crate::manifold) fn push<'scope, O, D, B>(
        &mut self,
        id: requests::Id,
        data: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        native: head::Head<'_, 'scope, 'd, A::Plan, O, D, B, ID>,
    ) -> Push
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let request = self.request;
        let total = self.connection;
        let feed = match self.entries.entry(id) {
            Ok(feed) => feed,
            Err(error) => return Push::Rejected(error),
        };
        self.body_credit.scope(|mut ledger| {
            unsafe { ledger.bind(feed) }.push(&mut ledger, native, data, boundary, request, total)
        })
    }

    pub(in crate::manifold) fn retire<O>(
        &mut self,
        id: requests::Id,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<Reset, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
    {
        let mut selected = self.entries.entry(id)?;
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                &selected.entry,
                selected.entry.slot_index(),
            ))
        };
        let slot = Live::project_raw(live);
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Active(task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { stop(place) };
                A::cancel(app.as_mut(), task);
                life.observe(Event::TaskCancelled(flow));
            }
            Entry::Streaming(task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { stop(place) };
                A::cancel(app.as_mut(), task);
            }
            Entry::Initial(initial, task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                let initial = unsafe { take_slot(place, initial) };
                A::cancel(app.as_mut(), task);
                Pending::discard(initial, h3.h3_mut(), id);
            }
            Entry::Chunk(chunk, task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                let chunk = unsafe { take_slot(place, chunk) };
                A::cancel(app.as_mut(), task);
                drop(chunk);
            }
            Entry::Response(initial) | Entry::Closing(initial) => {
                selected.idle();
                let initial = unsafe { take_slot(place, initial) };
                Pending::discard(initial, h3.h3_mut(), id);
            }
            Entry::Finishing => {
                selected.idle();
                unsafe { stop(place) };
            }
            Entry::Incoming(input) => {
                let proof = life.body(flow);
                return self.body_credit.scope(|mut ledger| {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.remove();
                            result.map(|()| Reset::Cancelled).map_err(Error::from)
                        }
                        None => {
                            selected.remove();
                            drop(proof);
                            Ok(Reset::Cancelled)
                        }
                    }
                });
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                let proof = life.body(flow);
                *entry = Entry::Stopped;
                selected.remove();
                drop(proof);
                return Ok(Reset::Cancelled);
            }
            Entry::Stopped => {
                let proof = life.body(flow);
                selected.remove();
                drop(proof);
                return Ok(Reset::Missing);
            }
        }
        selected.entry.discard();
        Ok(Reset::Cancelled)
    }

    pub(in crate::manifold) fn stop<'scope, O, B, const SEND_STOP: bool>(
        &mut self,
        id: requests::Id,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'scope, 'd, ID, B>,
        resident: Handle<'scope>,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<Stop, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
        B: Recv,
    {
        self.body_credit.scope(|mut ledger| {
            let proof = life.body(flow);
            let mut selected = self.entries.entry(id)?;
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                    &selected.entry,
                    selected.entry.slot_index(),
                ))
            };
            let slot = Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            let finished;
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    unsafe { stop(place) };
                }
                Entry::Stopped => {
                    drop(selected);
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Ignored);
                }
                entry @ (Entry::Reserved | Entry::Responding(_)) => {
                    *entry = Entry::Stopped;
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
                Entry::Duplex(state) => {
                    let state = unsafe { withdraw(place, state) };
                    let bytes = state.input.into_buffer().discard();
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(bytes));
                }
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.stop();
                            result.map_err(Error::from)?;
                        }
                        None => {
                            selected.stop();
                            drop(proof);
                        }
                    }
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
            }
            if finished {
                selected.entry.discard();
            }
            Ok(Stop::Task)
        })
    }
}

pub(in crate::manifold) fn drive<'scope, 'd, A, O, L, E, B, const ID: u8>(
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    mut app: Pin<&mut A>,
    life: &mut O,
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    parent: ready::Target<'d>,
) -> ControlFlow<(), Option<requests::Id>>
where
    A: head::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    L: rotation::Policy<'d>,
    E: state::State<'d>,
    B: Retain<'d>,
{
    use requests::Id;
    use sark_core::life::owners::Projection;

    let Some(mut live) = state.requests.entries.front::<false>() else {
        return ControlFlow::Continue(None);
    };
    let indexed = unsafe {
        depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
            &live.entry,
            live.entry.slot_index(),
        ))
    };
    let slot = Live::project_raw(indexed);
    let root = unsafe { ptr::addr_of_mut!((*slot).entry) };
    let id;
    let closing;
    let mut cancel;
    let mut task;
    let flush = 'poll: {
        let outcome = 'send: {
            let initial = match unsafe { &mut *root } {
                Entry::Incoming(input) => {
                    let input = ptr::from_mut(input);
                    return unsafe {
                        live.drive(
                            &mut state.requests.body_credit,
                            input,
                            app.as_mut(),
                            head::Head {
                                h3: &mut state.h3,
                                deadline: &mut state.deadline,
                                life,
                                conn,
                                handle,
                                now,
                            },
                            body::DEFAULT_BUILD_STEP_BUDGET,
                            parent,
                        )
                    };
                }
                Entry::Duplex(duplex) => {
                    let duplex = ptr::from_mut(duplex);
                    let flush = unsafe {
                        live.poll_duplex(
                            duplex,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                        )
                    };
                    if flush.is_continue() {
                        state.flush_h3(life, conn, handle);
                    }
                    return ControlFlow::Break(());
                }
                Entry::Reserved | Entry::Stopped => {
                    manifold::close_connection_scoped(conn, Error::Dispatch.code());
                    return ControlFlow::Break(());
                }
                Entry::Initial(initial, owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let initial = unsafe { take_slot(root, initial) };
                        A::cancel(app.as_mut(), owner);
                        Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = Some(unsafe { ptr::from_mut(owner).read() });
                    unsafe { take_slot(root, initial) }
                }
                Entry::Response(initial) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        let initial = unsafe { take_slot(root, initial) };
                        Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Closing(initial) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        let initial = unsafe { take_slot(root, initial) };
                        Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Responding(code) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        unsafe { stop(root) };
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = None;
                    let code = *code;
                    unsafe { stop(root) };
                    let method = unsafe { ptr::addr_of!((*slot).method).read() };
                    match status(
                        unsafe { vacant(root.cast::<u8>()) },
                        state.h3.h3_mut(),
                        id,
                        method,
                        code,
                        life,
                        handle,
                    ) {
                        Ok(initial) => initial,
                        Err(code) => break 'send Err(code),
                    }
                }
                Entry::Chunk(value, owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(handle, id.stream_id())
                    };
                    closing = false;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let chunk = unsafe { take_slot(root, value) };
                        A::cancel(app.as_mut(), owner);
                        drop(chunk);
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = None;
                    let task = unsafe { ptr::from_mut(owner).read() };
                    let owner = unsafe { take_slot(root, value) };
                    let sent = if O::STREAM_CHARGE {
                        state
                            .h3
                            .h3_mut()
                            .reply()
                            .send_with::<On, _>(id.target(), (owner, Boundary::More))
                            .map(Some)
                    } else {
                        state
                            .h3
                            .h3_mut()
                            .reply()
                            .send_with::<Off, _>(id.target(), (owner, Boundary::More))
                            .map(|_| None)
                    };
                    let charge = match sent {
                        Ok(charge) => charge,
                        Err((error, (owner, _))) if state.h3.h3().queues.is_pressure(&error) => {
                            drop(owner.into_uninit());
                            unsafe {
                                ptr::addr_of_mut!(
                                    (*root.cast::<Payload<Plan<Chunk<'d>>, A::Task>>()).other
                                )
                                .write(task);
                                root.cast::<Entry>().write(Entry::Chunk((), ()));
                            }
                            live.queue::<true, false>();
                            break 'poll if conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        Err((error, (owner, _))) => {
                            let code = failure::response(life, handle, id, error);
                            drop(owner);
                            A::cancel(app.as_mut(), task);
                            break 'send Err(code);
                        }
                    };
                    if let Some([charge]) = charge {
                        Projection::new(life).apply(Effect::new(
                            flow,
                            charge,
                            Change::StagingAcquired(Acquire::StreamChunk),
                        ));
                    }
                    if A::resume(app.as_mut(), &task).is_continue() {
                        unsafe { root.write(Entry::Streaming(task)) };
                        live.idle();
                        break 'poll if conn.view().is_closing() {
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        };
                    }
                    A::cancel(app.as_mut(), task);
                    break 'send Err(ErrorCode::Internal);
                }
                Entry::Finishing => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(handle, id.stream_id())
                    };
                    closing = false;
                    cancel = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        unsafe { stop(root) };
                        break 'poll finish(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel,
                        );
                    }
                    task = None;
                    unsafe { stop(root) };
                    match state.h3.h3_mut().reply().finish(id.target()) {
                        Ok(charge) => {
                            Projection::new(life).apply(Effect::new(
                                flow,
                                charge,
                                Change::StagingAcquired(Acquire::StreamChunk),
                            ));
                            break 'send Ok(Outcome::Completed);
                        }
                        Err(error) if state.h3.h3().queues.is_pressure(&error) => {
                            unsafe { root.write(Entry::Finishing) };
                            live.queue::<true, false>();
                            break 'poll if conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        Err(error) => break 'send Err(failure::response(life, handle, id, error)),
                    }
                }
                Entry::Active(owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(handle, id.stream_id())
                    };
                    closing = false;
                    cancel = None;
                    let outcome = if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        Ok(Outcome::Cancelled)
                    } else {
                        Err(ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    life.observe(Event::TaskCancelled(flow));
                    break 'poll finish(
                        live,
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        conn,
                        handle,
                        now,
                        id,
                        closing,
                        outcome,
                        cancel,
                    );
                }
                Entry::Streaming(owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancel = None;
                    let outcome = if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancel,
                    )
                    .is_break()
                    {
                        Ok(Outcome::Cancelled)
                    } else {
                        Err(ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    break 'poll finish(
                        live,
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        conn,
                        handle,
                        now,
                        id,
                        closing,
                        outcome,
                        cancel,
                    );
                }
            };
            match send(
                initial,
                &mut state.h3,
                &mut state.deadline,
                life,
                handle,
                now,
                id,
            ) {
                Ok(ControlFlow::Break(owner)) => {
                    drop(owner.into_uninit());
                    unsafe {
                        if let Some(task) = task {
                            ptr::addr_of_mut!(
                                (*root.cast::<Payload<Pending<'d, O::Retention>, A::Task>>()).other
                            )
                            .write(task);
                            root.cast::<Entry>().write(Entry::Initial((), ()));
                        } else {
                            root.cast::<Entry>().write(if closing {
                                Entry::Closing(())
                            } else {
                                Entry::Response(())
                            });
                        }
                    }
                    live.queue::<true, false>();
                    break 'poll if conn.view().is_closing() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    };
                }
                Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                    if let Some(owner) = task.take() {
                        if A::resume(app.as_mut(), &owner).is_continue() {
                            unsafe { root.write(Entry::Streaming(owner)) };
                            live.idle();
                            break 'poll if conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        task = Some(owner);
                    }
                    Err(ErrorCode::Internal)
                }
                Err(code) => Err(code),
            }
        };
        if let Some(task) = task {
            A::cancel(app, task);
        }
        finish(
            live,
            &mut state.h3,
            &mut state.deadline,
            life,
            conn,
            handle,
            now,
            id,
            closing,
            outcome,
            cancel,
        )
    };
    if flush.is_continue() {
        state.flush_h3(life, conn, handle);
    }
    ControlFlow::Break(())
}

pub(in crate::manifold) unsafe fn stop<I, C, D, T, R, B>(entry: *mut Entry<I, C, D, T, R, B>) {
    unsafe { entry.cast::<Entry>().write(Entry::Stopped) };
}

pub(in crate::manifold) unsafe fn take_slot<'a, I, C, D, T, R, B, V>(
    entry: *mut Entry<I, C, D, T, R, B>,
    value: &'a mut V,
) -> slot::Occupied<'a, V> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<V>>();
    unsafe {
        stop(entry);
        slot::raw::Vacant::new(&mut *value).assume_init()
    }
}

unsafe fn withdraw<I, C, D, T, R, B, V>(entry: *mut Entry<I, C, D, T, R, B>, field: *mut V) -> V {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

pub(in crate::manifold) fn stop_stream<'scope, 'd, B: Recv, const ID: u8>(
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    resident: Handle<'scope>,
    stream: stream::Id,
) {
    use dope_quic::errors::Code;
    use dope_quic::wire::stream::Direction;
    if !matches!(stream.direction(), Direction::Bidi) {
        return;
    }
    let code = ErrorCode::RequestCancelled;
    let app = Code::from_u16(code.wire_code());
    if let Err(error) = conn.try_stop(resident, app) {
        let error: manifold::Error = error.into();
        manifold::close_connection_scoped(conn, error.code());
    }
}

pub(in crate::manifold) fn send<'pending, 'd, P, M, O, E, const ID: u8>(
    owner: slot::Occupied<'pending, Pending<'d, M>>,
    h3: &mut manifold::Session<'d, P, block::Plan>,
    deadline: &mut E,
    life: &mut O,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    id: requests::Id,
) -> Result<ControlFlow<slot::Occupied<'pending, Pending<'d, M>>, response::State>, ErrorCode>
where
    P: rules::Policy,
    M: release::Mode,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    E: state::State<'d>,
{
    use deadline::Error;
    use life::exchange::Id;
    let flow = Id::new(handle, id.stream_id());
    let sent = Pending::send(owner, h3.h3_mut(), id, life, flow)
        .map_err(|error| failure::response(life, handle, id, error))?;
    if matches!(&sent, ControlFlow::Continue(response::State::Streaming)) {
        E::transition(deadline, id, Transition::ResponseCommitted, now).map_err(Error::code)?;
    }
    Ok(sent)
}

fn cancelled(
    result: Result<bool, manifold::Error>,
    failure: &mut Option<manifold::Error>,
) -> ControlFlow<()> {
    match result {
        Ok(false) => ControlFlow::Continue(()),
        Ok(true) => ControlFlow::Break(()),
        Err(error) => {
            *failure = Some(error);
            ControlFlow::Break(())
        }
    }
}

pub(in crate::manifold) fn status<'s, 'd, M, P, O, const ID: u8>(
    owner: slot::raw::Vacant<'s, Pending<'d, M>>,
    conn: &mut conn::Connection<'d, P, rules::RejectPush, block::Plan>,
    id: requests::Id,
    method: Method,
    code: Code,
    life: &mut O,
    handle: id::Handle<id::Driver<'d>, ID>,
) -> Result<slot::Occupied<'s, Pending<'d, M>>, ErrorCode>
where
    M: release::Mode,
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
        conn,
        id.target(),
        method,
        owner,
        Complete(Outcome::Rejected),
    )
    .status(code)
    .map_err(|error| failure::response(life, handle, id, error))
}

pub(in crate::manifold) fn finish<'d, A, M, O, E, B, const ID: u8>(
    mut slot: Occupied<'_, 'd, A, M, ID>,
    h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
    deadline: &mut E,
    life: &mut O,
    conn: &mut scope::Access<'_, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    id: requests::Id,
    closing: bool,
    outcome: Result<Outcome, ErrorCode>,
    cancel: Option<manifold::Error>,
) -> ControlFlow<()>
where
    A: head::Application<'d, ID>,
    M: release::Mode,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    E: state::State<'d>,
    B: Recv,
{
    use life::exchange::Id;
    let finished = slot.entry.get().finished;
    let removed = if closing || finished {
        slot.remove();
        Some(finished)
    } else {
        slot.idle();
        None
    };
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(code) => {
            if let Err(error) = session::discard_response(h3, life, handle, id.stream_id()) {
                manifold::close_connection_scoped(conn, error.code::<false>());
            }
            Projection::new(life, handle).reset(conn, id.target(), code);
            Outcome::Rejected
        }
    };
    let retired = match removed {
        Some(finished) => finish::removed(h3, deadline, now, conn, id, !finished),
        None => finish::retained(deadline, id, now),
    };
    Id::new(handle, id.stream_id()).retire(life, outcome);
    if let Err(error) = retired {
        manifold::close_connection_scoped(conn, error.code());
    }
    if let Some(error) = cancel {
        if let Err(discard) = session::discard_response(h3, life, handle, id.stream_id()) {
            manifold::close_connection_scoped(conn, discard.code::<false>());
        }
        manifold::close_connection_scoped(conn, error.code());
        return ControlFlow::Break(());
    }
    if conn.view().is_closing() {
        ControlFlow::Break(())
    } else {
        ControlFlow::Continue(())
    }
}

pub(in crate::manifold) unsafe fn vacant<'a, T>(tag: *mut u8) -> slot::raw::Vacant<'a, T> {
    let value = unsafe { ptr::addr_of_mut!((*tag.cast::<Payload<MaybeUninit<T>>>()).value) };
    unsafe { slot::raw::Vacant::new(&mut *value) }
}
