use std::{borrow::BorrowMut, mem, task};

use dope::{
    core::driver::{
        route::{Identity, KeyTag},
        schedule::ready::wake::{fanout, queue, table},
    },
    runtime::client,
};
use dope_fiber::{abi, context};
use o3::{base::cell::region, buffer::resident, depot::queue::resident::Fixed};

use crate::{
    client::{
        call::{self, unary},
        manifold::{
            channel, error,
            handle::{self, request},
            ops::cancels,
        },
        receive,
        state::ticket::Ticket,
    },
    metadata,
};

/// Retains the exact provider through every request transition.
pub struct Handle<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity = KeyTag<0>> {
    pub(super) port: &'life channel::Port<'d, ID>,
    pub(super) bound: client::Bound<'app, 'd, P>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Copy
    for Handle<'app, 'life, 'd, P, ID>
{
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Clone
    for Handle<'app, 'life, 'd, P, ID>
{
    fn clone(&self) -> Self {
        *self
    }
}

const _: () = {
    assert!(
        mem::size_of::<Handle<'static, 'static, 'static, str>>()
            == mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Option<Handle<'static, 'static, 'static, str>>>()
            == mem::size_of::<usize>()
    );
};

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Handle<'app, 'life, 'd, P, ID> {
    pub(super) const fn new(
        port: &'life channel::Port<'d, ID>,
        bound: client::Bound<'app, 'd, P>,
    ) -> Self {
        Self { port, bound }
    }

    pub fn wait_active(&self) -> impl abi::Fiber<'d, Output = Result<(), error::Error>> {
        Active { handle: Some(*self), slot: fanout::Registration::new() }
    }

    pub(super) fn try_start<T, C: crate::Codec>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        path: &[u8],
        target: Option<&[u8]>,
        metadata: &metadata::Metadata,
        codec: &mut C,
        message: &C::Encode,
    ) -> task::Poll<
        Result<
            handle::Call<'app, 'life, 'd, P, unary::Handle<'d, T>, ID>,
            error::Error,
        >,
    >
    where
        T: Ticket<resident::Shared<'d>>,
        cancels::Key: From<T>,
        unary::Handle<'d, T>: Into<cancels::Call<'d>>,
    {
        let shared = &self.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |source, scope, sink| {
                let done = (scope, sink);
                shared.drain(source, &done);
                let active = match source.open() {
                    Some(active) => active,
                    None => return task::Poll::Ready(Err(source.unavailable())),
                };
                let conn = active.connection();
                let result = active.session.start_single::<T, _, _>(
                    path, target, metadata, codec, message, &done,
                );
                let value = match active.admit(shared, result)? {
                    task::Poll::Ready(value) => value,
                    task::Poll::Pending => return task::Poll::Pending,
                };
                let call = shared.register(source, conn, value.completion.into(), value.stream, value, &done);
                task::Poll::Ready(Ok(handle::Call::new(
                    handle::Scope::new(self.port, conn, self.bound),
                    call,
                )))
            },
        )
    }

    pub fn poll_unary<'a, D: crate::Codec + 'a>(
        &'a self, path: &'a [u8], target: Option<&'a [u8]>, metadata: &'a metadata::Metadata,
        codec: &'a mut D, message: &'a D::Encode,
    ) -> impl abi::Fiber<'d, Output = Result<handle::Unary<'app, 'life, 'd, P, ID>, error::Error>> + 'a {
        Waiter::<_, _, D, _, receive::UnaryKey> {
            handle: Some(*self), path, target, metadata, codec, message,
            slot: queue::Registration::new(), kind: std::marker::PhantomData,
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Handle<'app, 'life, 'd, P, ID>
{
    fn try_open<T>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        path: &[u8],
        target: Option<&[u8]>,
        metadata: &metadata::Metadata,
    ) -> Result<handle::Call<'app, 'life, 'd, P, call::request::Stream<'d, T>, ID>, error::Error>
    where
        T: Ticket<resident::Shared<'d>>,
        cancels::Key: From<T>,
        call::request::Stream<'d, T>: Into<cancels::Call<'d>>,
    {
        let shared = &self.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |source, scope, sink| {
                let done = (scope, sink);
                shared.drain(source, &done);
                let active = match source.open() {
                    Some(active) => active,
                    None => return Err(source.unavailable()),
                };
                let conn = active.connection();
                let result = active.session.start_reply::<T>(path, target, metadata);
                active.ready.wake();
                let response = result?;
                let call = shared.register(
                    source, conn, response.completion.into(), response.stream, call::request::Stream { response }, &done,
                );
                Ok(handle::Call::new(handle::Scope::new(self.port, conn, self.bound), call))
            },
        )
    }

    pub fn open_request<'a>(
        &'a self, path: &'a [u8], target: Option<&'a [u8]>, metadata: &'a metadata::Metadata,
    ) -> impl abi::Fiber<'d, Output = Result<request::Stream<'app, 'life, 'd, P, ID>, error::Error>> + 'a
    where 'd: 'a {
        Open::<_, _, receive::UnaryKey> {
            handle: Some(*self), path, target, metadata, kind: std::marker::PhantomData,
        }
    }

    pub fn open_bidi<'a>(
        &'a self, path: &'a [u8], target: Option<&'a [u8]>, metadata: &'a metadata::Metadata,
    ) -> impl abi::Fiber<'d, Output = Result<handle::Bidi<'app, 'life, 'd, P, ID>, error::Error>> + 'a
    where 'd: 'a {
        Open::<_, _, receive::StreamKey> {
            handle: Some(*self), path, target, metadata, kind: std::marker::PhantomData,
        }
    }

    pub fn unary<'a, D: crate::Codec + 'a>(
        &'a self,
        path: &'a [u8],
        target: Option<&'a [u8]>,
        metadata: &'a metadata::Metadata,
        codec: D,
        message: &'a D::Encode,
    ) -> impl abi::Fiber<
        'd,
        Output = Result<handle::Delivery<'app, 'd, P, D::Owned<resident::Shared<'d>>>, error::Error>,
    > + 'a
    where
        'd: 'a,
    {
        channel::Unary::new(*self, path, target, metadata, codec, message)
    }

    pub fn stream<'a, D: crate::Codec + 'a>(
        &'a self, path: &'a [u8], target: Option<&'a [u8]>, metadata: &'a metadata::Metadata,
        codec: D, message: &'a D::Encode,
    ) -> impl abi::Fiber<'d, Output = Result<handle::Response<'app, 'life, 'd, P, ID>, error::Error>> + 'a
    where 'd: 'a {
        Waiter::<_, _, D, _, receive::StreamKey> {
            handle: Some(*self), path, target, metadata, codec, message,
            slot: queue::Registration::new(), kind: std::marker::PhantomData,
        }
    }
}

#[pin_project::pin_project]
struct Open<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, T> {
    handle: Option<Handle<'app, 'life, 'd, P, ID>>,
    path: &'a [u8],
    target: Option<&'a [u8]>,
    metadata: &'a metadata::Metadata,
    kind: std::marker::PhantomData<fn() -> T>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, T> abi::Fiber<'d>
    for Open<'_, 'app, 'life, 'd, P, ID, T>
where
    T: Ticket<resident::Shared<'d>>,
    cancels::Key: From<T>,
    call::request::Stream<'d, T>: Into<cancels::Call<'d>>,
{
    type Output = Result<handle::Call<'app, 'life, 'd, P, call::request::Stream<'d, T>, ID>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.project();
        let Some(handle) = this.handle.take() else { return task::Poll::Pending; };
        task::Poll::Ready(handle.try_open::<T>(
            context.as_mut().driver().state_token(), this.path, *this.target, this.metadata,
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
    kind: std::marker::PhantomData<fn() -> T>,
}

#[pin_project::pinned_drop]
impl<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec, C, T> PinnedDrop
    for Waiter<'a, 'app, 'life, 'd, P, ID, D, C, T>
{
    fn drop(self: std::pin::Pin<&mut Self>) {
        let this = self.project();
        if let Some(handle) = this.handle {
            handle.port.shared.sender_waiters.cancel(this.slot);
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec, C: BorrowMut<D>, T> abi::Fiber<'d>
    for Waiter<'_, 'app, 'life, 'd, P, ID, D, C, T>
where
    T: Ticket<resident::Shared<'d>>,
    cancels::Key: From<T>,
    unary::Handle<'d, T>: Into<cancels::Call<'d>>,
{
    type Output = Result<handle::Call<'app, 'life, 'd, P, unary::Handle<'d, T>, ID>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.project();
        let Some(handle) = this.handle.as_ref() else { return task::Poll::Pending; };
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
        let result = handle::poll_sender(handle.port, &wake, this.slot,
            handle.try_start::<T, D>(
                driver.state_token(), this.path, *this.target, this.metadata,
                this.codec.borrow_mut(), this.message,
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

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> abi::Fiber<'d>
    for Active<'app, 'life, 'd, P, ID>
{
    type Output = Result<(), error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.get_mut();
        let Some(handle) = this.handle else { return task::Poll::Pending; };
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
        let state = handle.port.shared.get_mut(driver.state_token());
        let result = if state.open().is_some() {
            Ok(())
        } else if let Some(error) = state.terminal() {
            Err(error)
        } else {
            match handle.port.shared.change_waiters.try_register(&mut this.slot, &wake) {
                Ok(()) => return task::Poll::Pending,
                Err(cause) => Err(error::Error::Change(cause)),
            }
        };
        this.slot.clear();
        this.handle = None;
        task::Poll::Ready(result)
    }
}
