use std::{convert::Infallible, mem::size_of};

use dope::core::driver::schedule::ready::wake::table;
use o3::{
    alloc,
    base::num::bounded,
    depot::{
        self,
        arena::slab::{self, key},
    },
    mem,
};

use crate::client::receive::{
    Cancel, Response, StreamKey, StreamTag, UnaryKey, UnaryResult, UnaryTag, budget,
};
use crate::client::{config, state::calls};

pub(in crate::client) struct Fault(mem::raw::Storage<crate::Status>);

impl Fault {
    pub(super) const fn new() -> Self {
        Self(mem::raw::Storage::new(()))
    }

    pub(super) fn release(&mut self, budget: &mut budget::Budget, charge: Option<budget::Charge>) {
        let Some(charge) = charge else {
            return;
        };
        if let Err(error) = budget.release(charge) {
            self.store(crate::Status::from(error));
        }
    }

    pub(super) fn reject(
        &mut self,
        budget: &mut budget::Budget,
        error: Error,
        charge: Option<budget::Charge>,
    ) -> crate::Status {
        self.release(budget, charge);
        match self.take() {
            Some(error) => error.take().0,
            None => crate::Status::claim(error),
        }
    }

    pub(in crate::client) fn store(&mut self, error: crate::Status) {
        if let Some(slot) = self.0.vacant() {
            slot.insert(error);
        }
    }

    pub(in crate::client) fn take(&mut self) -> Option<mem::raw::Occupied<'_, crate::Status>> {
        self.0.occupied()
    }

    pub(in crate::client) const fn has_error(&self) -> bool {
        self.0.get().is_some()
    }
}

pub(in crate::client) struct Delivery<T> {
    pub(super) value: Result<T, crate::Status>,
    pub(super) charge: Option<budget::Charge>,
}

pub(super) enum Completion {
    Pending,
    Ready(key::Handle<ReadyTag>),
}

pub(in crate::client) enum ReadyTag {}

pub(super) enum Stream {
    Empty,
    Open {
        head: key::Handle<EventTag>,
        tail: Tail,
    },
}

#[derive(Clone, Copy)]
pub(super) enum Tail {
    Open(key::Handle<EventTag>),
    Closed,
}

#[derive(Debug)]
pub(crate) enum EventTag {}

const _: () = assert!(size_of::<Stream>() <= 2 * size_of::<Option<key::Handle<EventTag>>>());

pub(in crate::client) struct Node<'d> {
    pub(super) delivery: Delivery<Response<'d>>,
    pub(super) next: Option<key::Handle<EventTag>>,
}

#[derive(Debug)]
pub(crate) enum Error {
    Completion(mem::Rejected<key::Handle<UnaryTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Duplicate(usize),
    Ready(usize),
    Stream(mem::Rejected<key::Handle<StreamTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Closed { key: key::Handle<StreamTag> },
    Event(mem::Rejected<key::Handle<EventTag>, key::Observation<{ u32::MAX }, Infallible>>),
    Link(mem::Rejected<key::Handle<EventTag>, key::Observation<{ u32::MAX }, Infallible>>),
    UnaryCapacity(slab::Vacancy),
    StreamCapacity(slab::Vacancy),
    ReadyCapacity(slab::Vacancy),
    EventCapacity(slab::Vacancy),
}

pub(in crate::client) struct Claims<'d> {
    pub(super) completions: slab::Store<Completion, UnaryTag>,
    pub(super) ready: slab::Store<Delivery<UnaryResult<'d>>, ReadyTag>,
    pub(super) streams: slab::Store<Stream, StreamTag>,
    pub(super) events: slab::Store<Node<'d>, EventTag>,
    pub(super) offset: usize,
    pub(in crate::client) budget: budget::Budget,
}

impl<'d> Claims<'d> {
    pub(super) fn try_new(limits: config::Limits) -> Result<Self, alloc::Error> {
        let input = limits.input();
        Ok(Self {
            completions: slab::Store::<_, UnaryTag>::try_new(limits.unary_count())?,
            ready: slab::Store::<_, ReadyTag>::try_new(input.done_count())?,
            streams: slab::Store::<_, StreamTag>::try_new(limits.call_count())?,
            events: slab::Store::<_, EventTag>::try_new(input.event_count())?,
            offset: limits.unary_count().get(),
            budget: budget::Budget::new(input.bytes(), input.owner_count().get()),
        })
    }

    pub(in crate::client) fn cancel_unary(&mut self, key: UnaryKey, fault: &mut Fault) -> Cancel {
        let Some(claim) = self.completions.remove(key.0) else {
            return Cancel::Missing;
        };
        let charge = match claim {
            Completion::Pending => None,
            Completion::Ready(ready) => {
                let mut value = match slab::raw::Occupied::try_new(&mut self.ready, ready) {
                    Ok(value) => value,
                    Err(_) => {
                        fault.store(crate::Status::claim(Error::Ready(ready.index() as usize)));
                        return Cancel::Missing;
                    }
                };
                let charge = value.get_mut().charge.take();
                value.discard();
                charge
            }
        };
        fault.release(&mut self.budget, charge);
        Cancel::Complete(key.slot())
    }

    pub(in crate::client) fn cancel_feed(&mut self, key: StreamKey, fault: &mut Fault) -> Cancel {
        let Some(stream) = self.streams.remove(key.0) else {
            return Cancel::Missing;
        };
        let mut next = match stream {
            Stream::Empty => None,
            Stream::Open { head, .. } => Some(head),
        };
        while let Some(key) = next {
            let mut node = match slab::raw::Occupied::try_new(&mut self.events, key) {
                Ok(node) => node,
                Err(cause) => {
                    fault.store(crate::Status::claim(Error::Event(cause)));
                    return Cancel::Missing;
                }
            };
            next = node.get().next;
            fault.release(&mut self.budget, node.get_mut().delivery.charge.take());
            node.discard();
        }
        Cancel::Complete(key.slot(self.offset))
    }

    pub(in crate::client) fn release(
        &mut self,
        target: calls::Target,
        fault: &mut Fault,
    ) -> Cancel {
        match target {
            calls::Target::Unary(key) => self.cancel_unary(key, fault),
            calls::Target::Streaming(key) => self.cancel_feed(key, fault),
        }
    }

    pub(in crate::client) fn cancel(
        &mut self,
        response: Option<calls::Response<'d>>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Option<calls::Target> {
        let response = response?;
        let calls::Response {
            target,
            metadata,
            deframer,
            message,
            ..
        } = response;
        fault.release(&mut self.budget, message.map(|buffered| buffered.charge));
        let cancel = self.release(target, fault);
        drop(metadata);
        drop(deframer);
        if let Cancel::Complete(slot) = cancel {
            // SAFETY: the original Shared lends this Claims owner's fixed completion table.
            unsafe {
                table::Table::wake_one(depot::raw::Proof::new((
                    waiters,
                    bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32)
                        .into(),
                )));
            }
        }
        Some(target)
    }

    pub(in crate::client) fn try_ready(
        &self,
        mode: calls::ResponseMode,
    ) -> Result<bool, crate::Status> {
        let result = match mode {
            calls::ResponseMode::Unary => self.ready.try_ready(),
            calls::ResponseMode::Streaming => self.events.try_ready(),
        };
        match result {
            Ok(()) => Ok(true),
            Err(slab::Vacancy::Full) => Ok(false),
            Err(cause @ slab::Vacancy::IdentityExhausted) => {
                Err(crate::Status::claim(match mode {
                    calls::ResponseMode::Unary => Error::ReadyCapacity(cause),
                    calls::ResponseMode::Streaming => Error::EventCapacity(cause),
                }))
            }
        }
    }

    fn push_unary(
        &mut self,
        key: UnaryKey,
        value: Result<UnaryResult<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Result<(), crate::Status> {
        let claims = &mut self.completions;
        let ready = &mut self.ready;
        let budget = &mut self.budget;
        let claim = match slab::raw::Occupied::try_new(claims, key.0) {
            Ok(claim) => claim.into_mut(),
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::Completion(cause), charge));
            }
        };
        if matches!(claim, Completion::Ready(_)) {
            drop(value);
            return Err(fault.reject(budget, Error::Duplicate(key.0.index() as usize), charge));
        }
        let slot = match slab::raw::Vacant::try_new(ready) {
            Ok(slot) => slot,
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::ReadyCapacity(cause), charge));
            }
        };
        let ready = slot.insert(Delivery { value, charge });
        *claim = Completion::Ready(ready);
        let slot = key.slot();
        // SAFETY: the original Shared lends this Claims owner's fixed completion table.
        unsafe {
            table::Table::wake_one(depot::raw::Proof::new((
                waiters,
                bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32).into(),
            )));
        }
        Ok(())
    }

    pub(super) fn push_event(
        &mut self,
        key: StreamKey,
        value: Result<Response<'d>, crate::Status>,
        charge: Option<budget::Charge>,
        waiters: &table::Table<'d>,
        fault: &mut Fault,
    ) -> Result<(), crate::Status> {
        let Self {
            streams,
            events,
            budget,
            ..
        } = self;
        let stream = match slab::raw::Occupied::try_new(streams, key.0) {
            Ok(stream) => stream.into_mut(),
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::Stream(cause), charge));
            }
        };
        let tail = match &*stream {
            Stream::Empty => None,
            Stream::Open {
                tail: Tail::Open(tail),
                ..
            } => Some(*tail),
            Stream::Open {
                tail: Tail::Closed, ..
            } => {
                drop(value);
                return Err(fault.reject(budget, Error::Closed { key: key.0 }, charge));
            }
        };
        let slot = match slab::raw::Vacant::try_new(events) {
            Ok(slot) => slot,
            Err(cause) => {
                drop(value);
                return Err(fault.reject(budget, Error::EventCapacity(cause), charge));
            }
        };
        let node = Node {
            delivery: Delivery { value, charge },
            next: None,
        };
        let closed = match &node.delivery.value {
            Err(_) | Ok(Response::Trailers { .. }) => true,
            Ok(Response::Headers { .. } | Response::Message { .. }) => false,
        };
        let ready = if let Some(tail) = tail {
            let (slot, mut previous) = match slot.try_split(tail) {
                Ok(entries) => entries,
                Err(cause) => {
                    let Delivery { value, charge } = node.delivery;
                    drop(value);
                    return Err(fault.reject(budget, Error::Link(cause), charge));
                }
            };
            let ready = slot.insert(node);
            previous.get_mut().next = Some(ready);
            ready
        } else {
            slot.insert(node)
        };
        let terminal = if closed {
            Tail::Closed
        } else {
            Tail::Open(ready)
        };
        match stream {
            stream @ Stream::Empty => {
                *stream = Stream::Open {
                    head: ready,
                    tail: terminal,
                };
            }
            Stream::Open { tail, .. } => *tail = terminal,
        }
        let slot = key.slot(self.offset);
        // SAFETY: the original Shared lends this Claims owner's fixed completion table.
        unsafe {
            table::Table::wake_one(depot::raw::Proof::new((
                waiters,
                bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(slot.index() as u32).into(),
            )));
        }
        Ok(())
    }

    pub(super) fn publish(
        &mut self,
        waiters: &table::Table<'d>,
        response: calls::Response<'d>,
        result: Result<crate::Status, crate::Status>,
        fault: &mut Fault,
    ) -> Result<(), crate::Status> {
        let calls::Response {
            target,
            metadata,
            message,
            ..
        } = response;
        let (message, charge) = match message {
            Some(calls::Buffered { frame, charge }) => (Some(frame), Some(charge)),
            None => (None, None),
        };
        match target {
            calls::Target::Unary(target) => {
                let value = match result {
                    Ok(status) => Ok(UnaryResult {
                        metadata,
                        message,
                        status,
                    }),
                    Err(status) => Err(status),
                };
                self.push_unary(target, value, charge, waiters, fault)?;
            }
            calls::Target::Streaming(target) => {
                let value = match result {
                    Ok(status) => Ok(Response::Trailers { status }),
                    Err(status) => Err(status),
                };
                self.push_event(target, value, charge, waiters, fault)?;
            }
        }
        Ok(())
    }
}
