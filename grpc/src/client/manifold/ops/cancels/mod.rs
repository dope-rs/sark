use std::{cell, mem, ops, ptr};

use dope::core::driver::route::Identity;
use o3::{depot, depot::arena::linked::fifo::ends};


use super::send::Upload;

mod raw;

use dope::{core::driver::schedule::ready, manifold::client::conn};
use o3::{
    alloc::{self, BoxSliceExt as _},
    buffer::resident,
};
use sark_h2::stream;

use crate::{
    client::{
        call::{bidi, request, response, unary},
        manifold::handle,
        receive, session,
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::client::manifold) enum Key {
    Unary(receive::UnaryKey),
    Stream(receive::StreamKey),
    Call(stream::Key),
}

impl From<receive::UnaryKey> for Key {
    fn from(value: receive::UnaryKey) -> Self {
        Self::Unary(value)
    }
}

impl From<receive::StreamKey> for Key {
    fn from(value: receive::StreamKey) -> Self {
        Self::Stream(value)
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

pub enum Call<'d> {
    Unary(unary::Handle<'d>),
    Response(response::Stream<'d>),
    Bidi(bidi::Stream<'d>),
    Send(bidi::Send<'d>),
}

impl<'d> From<unary::Handle<'d>> for Call<'d> {
    fn from(value: unary::Handle<'d>) -> Self {
        Self::Unary(value)
    }
}

impl<'d> From<request::Stream<'d>> for Call<'d> {
    fn from(value: request::Stream<'d>) -> Self {
        Self::Unary(value.response)
    }
}

impl<'d> From<response::Stream<'d>> for Call<'d> {
    fn from(value: response::Stream<'d>) -> Self {
        Self::Response(value)
    }
}

impl<'d> From<bidi::Stream<'d>> for Call<'d> {
    fn from(value: bidi::Stream<'d>) -> Self {
        Self::Bidi(value)
    }
}

impl<'d> From<bidi::Send<'d>> for Call<'d> {
    fn from(value: bidi::Send<'d>) -> Self {
        Self::Send(value)
    }
}

impl<'d> Call<'d> {
    fn keys(&self) -> (Key, stream::Key) {
        match self {
            Self::Unary(call) => (Key::Unary(call.completion), call.stream),
            Self::Response(stream) => (Key::Stream(stream.completion), stream.stream),
            Self::Bidi(stream) => (
                Key::Stream(stream.response.completion),
                stream.response.stream,
            ),
            Self::Send(send) => (Key::Call(send.stream), send.stream),
        }
    }

    /// The primary owner check proved this response claim was retired before
    /// its position was record again. Only its stream reset remains live.
    fn fallback(self) -> Self {
        match self {
            Self::Response(response) => Self::Send(bidi::Send {
                brand: response.brand,
                stream: response.stream,
            }),
            call => call,
        }
    }

    pub(in crate::client::manifold) fn cancel<R: receive::policies::Policy>(
        self,
        session: &mut session::Session<'d, 'd, resident::Shared<'d>>,
        done: &R,
    ) {
        let state = &mut session.state;
        match self {
            Self::Unary(call) => {
                state.cancel_unary(call.stream, call.completion, done);
            }
            Self::Response(stream) | Self::Bidi(bidi::Stream { response: stream }) => {
                state.cancel_feed(stream.stream, stream.completion, done);
            }
            Self::Send(send) => {
                let _ = state.cancel(send.stream, done);
            }
        }
    }
}

/// The original affine call, admitted together with its cancellation positions.
/// Transitions keep its native keys; no separate index or allocation is stored.
#[repr(transparent)]
pub struct Registered<T>(T);

impl<T> Registered<T> {
    pub(in crate::client::manifold) fn into_call<'d>(self) -> Registered<Call<'d>>
    where
        T: Into<Call<'d>>,
    {
        Registered(self.0.into())
    }
}

impl<'d> Upload<'d> for request::Stream<'d> {
    type Finished<'app, 'life, P: ?Sized + 'app, ID: Identity>
        = handle::Unary<'app, 'life, 'd, P, ID>
    where
        'd: 'app + 'life,
        ID: 'life;
    const CONSUMED: crate::Reason = crate::Reason::RequestConsumed;

    fn key(&self) -> stream::Key {
        self.response.stream
    }

    fn into_finished<'app, 'life, P: ?Sized + 'app, ID: Identity>(
        stream: Registered<Self>,
        scope: handle::Scope<'app, 'life, 'd, P, ID>,
    ) -> Self::Finished<'app, 'life, P, ID>
    where
        'd: 'app,
    {
        handle::Unary::new(scope, Registered(stream.0.response))
    }
}

impl<'d> Upload<'d> for bidi::Stream<'d> {
    type Finished<'app, 'life, P: ?Sized + 'app, ID: Identity>
        = handle::Response<'app, 'life, 'd, P, ID>
    where
        'd: 'app + 'life,
        ID: 'life;
    const CONSUMED: crate::Reason = crate::Reason::BidiConsumed;

    fn key(&self) -> stream::Key {
        self.response.stream
    }

    fn into_finished<'app, 'life, P: ?Sized + 'app, ID: Identity>(
        stream: Registered<Self>,
        scope: handle::Scope<'app, 'life, 'd, P, ID>,
    ) -> Self::Finished<'app, 'life, P, ID>
    where
        'd: 'app,
    {
        handle::Response::new(scope, Registered(stream.0.response))
    }
}

impl<'d> Upload<'d> for bidi::Send<'d> {
    type Finished<'app, 'life, P: ?Sized + 'app, ID: Identity>
        = ()
    where
        'd: 'app + 'life,
        ID: 'life;
    const CONSUMED: crate::Reason = crate::Reason::BidiSendConsumed;

    fn key(&self) -> stream::Key {
        self.stream
    }

    fn into_finished<'app, 'life, P: ?Sized + 'app, ID: Identity>(
        _stream: Registered<Self>,
        _scope: handle::Scope<'app, 'life, 'd, P, ID>,
    ) -> Self::Finished<'app, 'life, P, ID>
    where
        'd: 'app,
    {}
}

impl<T> ops::Deref for Registered<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<'d> Registered<bidi::Stream<'d>> {
    pub(in crate::client::manifold) fn split(
        self,
    ) -> (
        Registered<bidi::Send<'d>>,
        Registered<response::Stream<'d>>,
    ) {
        let (send, response) = self.0.split();
        (Registered(send), Registered(response))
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
    pub(in crate::client::manifold) fn register<T>(
        self,
        conn: conn::Id<'d, ID>,
        key: Key,
        stream: stream::Key,
        value: T,
    ) -> Registered<T> {
        for key in [key, Key::Call(stream)] {
            // SAFETY: Shared supplies this queue's final empty-front result and
            // a native call admitted by the State that sized its fixed region.
            let entry = unsafe { self.0.entry(key) };
            unsafe { entry.register(conn, key) };
        }
        Registered(value)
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
    fn enqueue(&self, entry: &raw::Entry<'d, ID>, call: Call<'d>) {
        // SAFETY: the affine primary token or the checked fallback Parked phase
        // owns this detached registered position. Initialization precedes publish.
        unsafe { entry.enqueue(call) };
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
        record: Registered<Call<'d>>,
    ) {
        let call = record.0;
        let (primary, stream) = call.keys();
        // SAFETY: Registered preserves the native keys from this channel's
        // admitted State and no queue loan escapes before the final wake.
        let entry = unsafe { self.entry(primary) };
        if !matches!(primary, Key::Call(_))
            && entry.owner().map(|(owner, _)| owner) == Some((conn, primary))
        {
            self.enqueue(entry, call);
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
                Phase::Parked => self.enqueue(entry, call.fallback()),
                Phase::Queued => return,
            }
        }
        if let Some(ready) = self.ready.get() {
            ready.wake();
        }
    }

    pub(in crate::client::manifold) fn pop(
        &self,
    ) -> Result<(conn::Id<'d, ID>, Call<'d>), Empty<'_, 'd, ID>> {
        let Some(front) = self.ends.head() else { return Err(Empty(self)); };
        // The initialized front and its successor belong to this unchanged queue.
        let entry = unsafe { front.as_ref() };
        let value = unsafe { entry.take() };
        let next = entry.next.take();
        unsafe { depot::raw::EndsPop::advance(&self.ends, next) };
        Ok(value)
    }
}

const _: () = {
    assert!(mem::size_of::<Registered<Call<'static>>>() == mem::size_of::<Call<'static>>());
    assert!(mem::size_of::<Call<'static>>() <= 32);
    assert!(!mem::needs_drop::<Call<'static>>());
    assert!(mem::size_of::<raw::Entry<'static, dope::core::driver::route::KeyTag<0>>>() <= 80);
};
