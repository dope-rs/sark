use crate::client::receive;
use dope::{
    core::driver::{route::Identity, schedule::ready},
    manifold::client::conn,
};
use o3::{
    alloc::{self, BoxSliceExt as _},
    depot,
    depot::arena::linked::fifo::ends,
};
use sark_h2::stream;
use std::{cell, mem, ptr};

mod raw;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Unary(receive::UnaryKey),
    Stream(receive::StreamKey),
    Call(stream::Key),
}

impl From<(stream::Key, receive::UnaryKey)> for Key {
    fn from((_, key): (stream::Key, receive::UnaryKey)) -> Self {
        Self::Unary(key)
    }
}

impl From<(stream::Key, receive::StreamKey)> for Key {
    fn from((_, key): (stream::Key, receive::StreamKey)) -> Self {
        Self::Stream(key)
    }
}

impl From<(stream::Key, ())> for Key {
    fn from((key, ()): (stream::Key, ())) -> Self {
        Self::Call(key)
    }
}

impl Key {
    fn index(self, offset: usize, claims: usize) -> usize {
        match self {
            Self::Unary(key) => key.slot().index(),
            Self::Stream(key) => key.slot(offset).index(),
            Self::Call(key) => claims + depot::raw::Key::index(key),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Parked,
    Queued,
}

/// The native empty-front result, consumed before another queue operation.
pub(in crate::client::manifold) struct Empty<'a, 'd, ID: Identity>(&'a Queue<'d, ID>);

impl<'d, ID: Identity> Empty<'_, 'd, ID> {
    pub(in crate::client::manifold) fn register(
        self,
        conn: conn::Id<'d, ID>,
        key: Key,
        stream: stream::Key,
    ) {
        for key in [key, Key::Call(stream)] {
            // SAFETY: Shared supplies this queue's final empty-front result and
            // a native call admitted by the State that sized its fixed region.
            let entry = unsafe { self.0.entry(key) };
            unsafe { entry.register(conn, key) };
        }
    }
}

pub(in crate::client::manifold) struct Queue<'d, ID: Identity> {
    entries: Box<[raw::Entry<'d, ID>]>,
    offset: usize,
    claims: usize,
    ends: ends::Cell<Option<ptr::NonNull<raw::Entry<'d, ID>>>>,
    ready: cell::Cell<Option<ready::Target<'d>>>,
}

impl<'d, ID: Identity> Queue<'d, ID> {
    pub(in crate::client::manifold) fn try_new(
        claims: usize,
        calls: usize,
        offset: usize,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: Box::try_init(
                claims.checked_add(calls).ok_or(alloc::Error::Overflow)?,
                raw::Entry::new,
            )?,
            offset,
            claims,
            ends: ends::Cell::empty(),
            ready: cell::Cell::new(None),
        })
    }

    pub(in crate::client::manifold) fn ready(&self, ready: ready::Target<'d>) {
        self.ready.set(Some(ready));
    }

    /// Appends the exact initialized payload whose detached position is retained
    /// by the caller's native phase proof.
    fn enqueue(&self, entry: &raw::Entry<'d, ID>, stream: stream::Key) {
        // SAFETY: the affine primary token or the checked fallback Parked phase
        // owns this detached registered position. Initialization precedes publish.
        unsafe { entry.enqueue(stream) };
        let index = ptr::NonNull::from(entry);
        let previous = self.ends.back();
        if let Some(previous) = previous {
            // The unchanged tail belongs to this fixed initialized queue.
            unsafe { previous.as_ref() }.next.set(Some(index));
        }
        ends::Cell::push_back(unsafe { depot::raw::Proof::new((&self.ends, index, previous)) });
    }

    pub(in crate::client::manifold) fn push(
        &self,
        conn: conn::Id<'d, ID>,
        primary: Key,
        stream: stream::Key,
    ) {
        // SAFETY: The private Call issuer preserves the native keys from this channel's
        // admitted State and no queue loan escapes before the final wake.
        let entry = unsafe { self.entry(primary) };
        if !matches!(primary, Key::Call(_))
            && entry.owner().map(|(owner, _)| owner) == Some((conn, primary))
        {
            self.enqueue(entry, stream);
        } else {
            let key = Key::Call(stream);
            // SAFETY: the same native call retains this stream position in the
            // same immutable allocation, including after its claim is retired.
            let entry = unsafe { self.entry(key) };
            let Some((owner, phase)) = entry.owner() else {
                return;
            };
            if owner != (conn, key) {
                return;
            }
            match phase {
                Phase::Parked => self.enqueue(entry, stream),
                Phase::Queued => return,
            }
        }
        if let Some(ready) = self.ready.get() {
            ready.wake();
        }
    }

    pub(in crate::client::manifold) fn pop(
        &self,
    ) -> Result<(conn::Id<'d, ID>, Key, stream::Key), Empty<'_, 'd, ID>> {
        let Some(front) = self.ends.head() else {
            return Err(Empty(self));
        };
        // The initialized front and its successor belong to this unchanged queue.
        let entry = unsafe { front.as_ref() };
        let value = unsafe { entry.take() };
        let next = entry.next.take();
        unsafe { depot::raw::EndsPop::advance(&self.ends, next) };
        Ok(value)
    }
}

const _: () =
    assert!(mem::size_of::<raw::Entry<'static, dope::core::driver::route::KeyTag<0>>>() <= 80);
