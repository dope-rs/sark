use std::{borrow::BorrowMut, marker::PhantomData, mem, pin::Pin, task};

use dope::{
    core::client,
    core::driver::{
        route::{Identity, KeyTag},
        schedule::ready::wake::{fanout, queue},
    },
    manifold::client::conn,
};
use dope_fiber::task::{Fiber, context::PollCall};
use o3::{base::cell::region, depot::queue::resident::Fixed};
use sark_core::manifold::stream::Boundary;

use crate::{
    client::{
        manifold::{
            channel,
            conn::State,
            error, handle,
            ops::cancels::{self, sealed},
        },
        receive,
        state::ticket::Ticket,
    },
    metadata,
};

/// Retains the exact provider through every request transition.
pub struct Handle<'app, 'life: 'app, 'd: 'app, P: ?Sized + 'app, ID: Identity = KeyTag<0>> {
    pub(in crate::client::manifold) port: &'life channel::Port<'d, ID>,
    pub(in crate::client::manifold) bound: client::Bound<'app, 'd, P>,
}

impl<'app, P: ?Sized + 'app, ID: Identity> Copy for Handle<'app, '_, '_, P, ID> {}

impl<'app, P: ?Sized + 'app, ID: Identity> Clone for Handle<'app, '_, '_, P, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

const _: () = {
    assert!(mem::size_of::<Handle<'static, 'static, 'static, str>>() == mem::size_of::<usize>());
    assert!(
        mem::size_of::<Option<Handle<'static, 'static, 'static, str>>>() == mem::size_of::<usize>()
    );
};

impl<'app, 'life, 'd, P: ?Sized + 'app, ID: Identity> Handle<'app, 'life, 'd, P, ID> {
    pub(super) const fn new(
        port: &'life channel::Port<'d, ID>,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self {
        Self { port, bound }
    }

    pub fn wait_active(&self) -> impl Fiber<'d, Output = Result<(), error::Error>> {
        Active {
            handle: Some(*self),
            slot: fanout::Registration::new(),
        }
    }

    fn try_call<T: Ticket<'d>, const SEND: bool>(
        &self,
        conn: conn::Id<'d, ID>,
        empty: cancels::Empty<'life, 'd, ID>,
        state: &mut State<'d, ID>,
        call: (crate::Key, T),
    ) -> Result<handle::Call<'app, 'life, 'd, P, T, SEND, ID>, error::Error>
    where
        cancels::Key: From<(crate::Key, T)>,
    {
        let key = call.into();
        let rows = sealed::try_register(empty, conn, key).map_err(|cause| {
            let shared = &self.port.shared;
            let mut changed = false;
            shared.cancel(state, conn, key, &mut changed);
            if changed {
                shared.refill(state);
            }
            error::Error::Cancel(cause)
        })?;
        Ok(handle::Call {
            port: self.port,
            connection: conn,
            rows,
            bound: self.bound,
            call: Some(call),
        })
    }

    pub(super) fn try_start<T, C: crate::Codec>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        path: &[u8],
        target: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut C,
        message: &C::Encode,
    ) -> task::Poll<Result<handle::Call<'app, 'life, 'd, P, T, false, ID>, error::Error>>
    where
        T: Ticket<'d>,
        cancels::Key: From<(crate::Key, T)>,
    {
        let shared = &self.port.shared;
        let source = shared.get_mut(token);
        let (conn, active) = match source.phase.open() {
            Some(active) => active,
            None => return task::Poll::Ready(Err(source.unavailable())),
        };
        let result = active.session.reserve(codec, message).map(|payload| {
            let payload = payload?;
            let call =
                active
                    .session
                    .start_reply::<T>(&mut source.input, path, target, metadata)?;
            active.session.send(
                &mut source.input,
                call.0,
                payload,
                Boundary::End,
                &shared.completion_waiters,
            )?;
            Ok(call)
        });
        let value = match active.admit(shared, result)? {
            task::Poll::Ready(value) => value,
            task::Poll::Pending => return task::Poll::Pending,
        };
        task::Poll::Ready(self.try_call(*conn, shared.drain(source), source, value))
    }

    pub fn poll_unary<'a, D: crate::Codec + 'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
        codec: &'a mut D,
        message: &'a D::Encode,
    ) -> impl Fiber<
        'd,
        Output = Result<
            handle::Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>,
            error::Error,
        >,
    > + 'a {
        Waiter::<_, _, D, _, receive::UnaryKey> {
            handle: Some(*self),
            path,
            target,
            metadata,
            codec,
            message,
            slot: queue::Registration::new(),
            kind: PhantomData,
        }
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, ID: Identity> Handle<'app, 'life, 'd, P, ID> {
    fn try_open<T>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        path: &[u8],
        target: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<handle::Call<'app, 'life, 'd, P, T, true, ID>, error::Error>
    where
        T: Ticket<'d>,
        cancels::Key: From<(crate::Key, T)>,
    {
        let shared = &self.port.shared;
        let source = token.borrow_mut(&shared.state);
        let empty = shared.drain(source);
        let (conn, active) = match source.phase.open() {
            Some(active) => active,
            None => return Err(source.unavailable()),
        };
        let result = active
            .session
            .start_reply::<T>(&mut source.input, path, target, metadata);
        active.ready.wake();
        let response = result?;
        self.try_call(*conn, empty, source, response)
    }

    pub fn open_request<'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
    ) -> impl Fiber<
        'd,
        Output = Result<
            handle::Call<'app, 'life, 'd, P, receive::UnaryKey, true, ID>,
            error::Error,
        >,
    > + 'a
    where
        'd: 'a,
    {
        Open::<_, _, receive::UnaryKey> {
            handle: Some(*self),
            path,
            target,
            metadata,
            kind: PhantomData,
        }
    }

    pub fn open_bidi<'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
    ) -> impl Fiber<
        'd,
        Output = Result<
            handle::Call<'app, 'life, 'd, P, receive::StreamKey, true, ID>,
            error::Error,
        >,
    > + 'a
    where
        'd: 'a,
    {
        Open::<_, _, receive::StreamKey> {
            handle: Some(*self),
            path,
            target,
            metadata,
            kind: PhantomData,
        }
    }

    pub fn unary<'a, D: crate::Codec + 'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
        codec: D,
        message: &'a D::Encode,
    ) -> impl Fiber<'d, Output = Result<handle::Delivery<'app, 'd, P, D::Decode<'d>>, error::Error>> + 'a
    where
        'd: 'a,
    {
        channel::Unary::new(*self, path, target, metadata, codec, message)
    }

    pub fn stream<'a, D: crate::Codec + 'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
        codec: D,
        message: &'a D::Encode,
    ) -> impl Fiber<
        'd,
        Output = Result<
            handle::Call<'app, 'life, 'd, P, receive::StreamKey, false, ID>,
            error::Error,
        >,
    > + 'a
    where
        'd: 'a,
    {
        Waiter::<_, _, D, _, receive::StreamKey> {
            handle: Some(*self),
            path,
            target,
            metadata,
            codec,
            message,
            slot: queue::Registration::new(),
            kind: PhantomData,
        }
    }
}

#[pin_project::pin_project]
struct Open<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, T> {
    handle: Option<Handle<'app, 'life, 'd, P, ID>>,
    path: &'a [u8],
    target: Option<&'a [u8]>,
    metadata: &'a metadata::Metadata,
    kind: PhantomData<fn() -> T>,
}

impl<'app, 'life, 'd, P: ?Sized + 'app, ID: Identity, T> Fiber<'d>
    for Open<'_, 'app, 'life, 'd, P, ID, T>
where
    T: Ticket<'d>,
    cancels::Key: From<(crate::Key, T)>,
{
    type Output = Result<handle::Call<'app, 'life, 'd, P, T, true, ID>, error::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let Some(handle) = this.handle.take() else {
            return task::Poll::Pending;
        };
        task::Poll::Ready(handle.try_open::<T>(
            context.driver().state_token(),
            this.path,
            *this.target,
            this.metadata,
        ))
    }
}

#[pin_project::pin_project(PinnedDrop)]
struct Waiter<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec, C, T> {
    handle: Option<Handle<'app, 'life, 'd, P, ID>>,
    slot: queue::Registration<'life, 'd, Fixed<1>>,
    path: &'a [u8],
    target: Option<&'a [u8]>,
    metadata: &'a metadata::Metadata,
    codec: C,
    message: &'a D::Encode,
    kind: PhantomData<fn() -> T>,
}

#[pin_project::pinned_drop]
impl<'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec, C, T> PinnedDrop
    for Waiter<'_, 'app, '_, '_, P, ID, D, C, T>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let Some(handle) = this.handle {
            handle.port.shared.sender_waiters.cancel(this.slot);
        }
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, ID: Identity, D: crate::Codec, C: BorrowMut<D>, T> Fiber<'d>
    for Waiter<'_, 'app, 'life, 'd, P, ID, D, C, T>
where
    T: Ticket<'d>,
    cancels::Key: From<(crate::Key, T)>,
{
    type Output = Result<handle::Call<'app, 'life, 'd, P, T, false, ID>, error::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let Some(handle) = this.handle.as_ref() else {
            return task::Poll::Pending;
        };
        let wake = context.completion();
        let driver = context.driver();
        let result = handle::poll_sender(
            handle.port,
            &wake,
            this.slot,
            handle.try_start::<T, D>(
                driver.state_token(),
                this.path,
                *this.target,
                this.metadata,
                this.codec.borrow_mut(),
                this.message,
            ),
        );
        if result.is_ready() {
            this.slot.clear();
            *this.handle = None;
        }
        result
    }
}

struct Active<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> {
    handle: Option<Handle<'app, 'life, 'd, P, ID>>,
    slot: fanout::Registration<'life, 'd>,
}

impl<'app, 'd, P: ?Sized + 'app, ID: Identity> Fiber<'d> for Active<'app, '_, 'd, P, ID> {
    type Output = Result<(), error::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let Some(handle) = this.handle else {
            return task::Poll::Pending;
        };
        let wake = context.completion();
        let driver = context.driver();
        let state = handle.port.shared.get_mut(driver.state_token());
        let result = if state.open().is_some() {
            Ok(())
        } else if let Some(error) = state.terminal() {
            Err(error)
        } else {
            match handle
                .port
                .shared
                .change_waiters
                .try_register(&mut this.slot, &wake)
            {
                Ok(()) => return task::Poll::Pending,
                Err(cause) => Err(error::Error::Change(cause)),
            }
        };
        this.slot.clear();
        this.handle = None;
        task::Poll::Ready(result)
    }
}
