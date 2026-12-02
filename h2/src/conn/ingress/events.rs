use std::num::NonZero;

use o3::{alloc, depot::queue::ring};

use crate::{
    conn::{self, event},
    frame::numbers,
    stream,
};

type Queue<'d, S, B, E, R> = ring::Fifo<event::Event<'d, R, S, B, E>>;
pub(crate) type Vacant<'a, 'd, S, B, E, R> = ring::Vacant<'a, Queue<'d, S, B, E, R>>;

pub(crate) struct Events<'d, R: crate::Role, S, B, E: event::Evidence = event::Retirement> {
    pub(in crate::conn) queue: Queue<'d, S, B, E, R>,
}

impl<'d, S, B, E: event::Evidence, R: crate::Role> Events<'d, R, S, B, E> {
    pub(crate) fn try_new(
        capacity: NonZero<u32>,
        first: Option<event::Event<'d, R, S, B, E>>,
    ) -> Result<Self, alloc::Error> {
        let queue = ring::Fifo::try_with(capacity, first)?;
        Ok(Self { queue })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub(crate) fn cancel(&mut self, key: stream::Key) {
        for _ in 0..self.queue.len() {
            let Some(front) = self.queue.front_entry() else {
                break;
            };
            if matches!(
                front.get(),
                event::Event::Head { stream_id, .. }
                    | event::Event::Trailers { stream_id, .. }
                    | event::Event::Data { stream_id, .. }
                    | event::Event::StreamReset { stream_id, .. }
                    if *stream_id == key
            ) {
                front.discard();
            } else {
                let (event, vacant) = front.take();
                vacant.push_back(event);
            }
        }
    }

    pub(crate) fn push(&mut self, event: event::Event<'d, R, S, B, E>) -> Result<(), conn::Error> {
        self.vacant()?.push_back(event);
        Ok(())
    }

    pub(crate) fn vacant(&mut self) -> Result<Vacant<'_, 'd, S, B, E, R>, conn::Error> {
        let full = self.full();
        self.queue.vacant().ok_or(full)
    }

    pub(crate) fn try_admit(&self) -> Result<(), conn::Error> {
        if self.queue.is_full() {
            Err(self.full())
        } else {
            Ok(())
        }
    }

    fn full(&self) -> conn::Error {
        conn::Error::EventFull {
            used: self.queue.len(),
            limit: self.queue.capacity(),
        }
    }
}

/// An admitted terminal notification retained until stream cleanup commits.
pub(crate) struct Reset<'a, 'd, S, B, E: event::Evidence, R: crate::Role> {
    vacant: Vacant<'a, 'd, S, B, E, R>,
    validation: Option<event::Rejected>,
}

impl<'a, 'd, S, B, E: event::Evidence, R: crate::Role> Reset<'a, 'd, S, B, E, R> {
    pub(crate) fn new(vacant: Vacant<'a, 'd, S, B, E, R>, check: Option<event::Rejected>) -> Self {
        Self {
            vacant,
            validation: check,
        }
    }

    pub(crate) fn commit(
        self,
        stream: stream::Key,
        error: numbers::ErrorCode,
        retired: Option<E::Retired>,
    ) {
        self.vacant.push_back(event::Event::StreamReset {
            stream_id: stream,
            error,
            retired,
            validation: self.validation,
        });
    }
}
