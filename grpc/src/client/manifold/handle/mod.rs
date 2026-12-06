use std::task;

use dope::core::executor::task::{Fiber, context};
use dope::{
    core::client,
    core::driver::{
        route::Identity,
        schedule::ready::wake::{self, queue, table},
    },
    manifold::client::{close, conn},
};
use o3::{base::cell::region, depot::queue::resident::Fixed};
use sark_core::manifold::stream::Boundary;
use sark_h2::stream;

use crate::client::{
    manifold::{
        channel,
        conn::State,
        error,
        ops::{
            Upload,
            cancels::{self, sealed},
        },
    },
    receive,
    state::ticket::{Consume, Ticket},
};

type Wait<'a, 'target, 'd> = Option<(
    &'a mut Option<table::Registration<'target, 'd>>,
    &'a wake::Waker<'d>,
)>;

type Halves<'app, 'life, 'd, P, ID> = (
    Call<'app, 'life, 'd, P, (), true, ID>,
    Call<'app, 'life, 'd, P, receive::StreamKey, false, ID>,
);

#[must_use]
pub struct Call<'app, 'life: 'app, 'd: 'app, P: ?Sized + 'app, K, const SEND: bool, ID: Identity>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(super) port: &'life channel::Port<'d, ID>,
    pub(super) connection: conn::Id<'d, ID>,
    pub(in crate::client::manifold) bound: client::Bound<'app, 'd, P>,
    pub(super) call: Option<(stream::Key, K)>,
}

impl<'app, P: ?Sized + 'app, K, const SEND: bool, ID: Identity> Drop
    for Call<'app, '_, '_, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    fn drop(&mut self) {
        if let Some(target) = sealed::release(self) {
            target.wake();
        }
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, K: Copy, const SEND: bool, ID: Identity>
    Call<'app, 'life, 'd, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(in crate::client::manifold) fn new(
        handle: channel::Handle<'app, 'life, 'd, P, ID>,
        conn: conn::Id<'d, ID>,
        state: &mut State<'d, ID>,
        call: (stream::Key, K),
    ) -> Self {
        sealed::register(handle.port.shared.drain(state), conn, call.into(), call.0);
        Self {
            port: handle.port,
            connection: conn,
            bound: handle.bound,
            call: Some(call),
        }
    }
}

impl<'app, 'd, P: ?Sized + 'app, const SEND: bool, ID: Identity>
    Call<'app, '_, 'd, P, receive::StreamKey, SEND, ID>
{
    pub fn recv<'a, D: crate::Codec + 'a>(
        &'a mut self,
        codec: D,
    ) -> impl Fiber<
        'd,
        Output = Result<Delivery<'app, 'd, P, receive::Decoded<D::Decode<'d>>>, error::Error>,
    > + 'a
    where
        'd: 'a,
    {
        Recv::new(self, codec)
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, K: Ticket<'d> + Unpin, ID: Identity> Fiber<'d>
    for Call<'app, 'life, 'd, P, K, true, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    type Output = Result<Call<'app, 'life, 'd, P, K, false, ID>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        match this.poll_finish(context.driver().state_token())? {
            task::Poll::Ready(()) => task::Poll::Ready(Ok(Call {
                port: this.port,
                connection: this.connection,
                bound: this.bound,
                call: this.call.take(),
            })),
            task::Poll::Pending => task::Poll::Pending,
        }
    }
}

impl<'app, 'd, P: ?Sized + 'app, ID: Identity> Fiber<'d> for Call<'app, '_, 'd, P, (), true, ID> {
    type Output = Result<(), error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let task::Poll::Ready(()) = this.poll_finish(context.driver().state_token())? else {
            return task::Poll::Pending;
        };
        this.call = None;
        task::Poll::Ready(Ok(()))
    }
}

impl<'app, 'd, P: ?Sized + 'app, K: Upload, ID: Identity> Call<'app, '_, 'd, P, K, true, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub fn send<'a, D: crate::Codec + 'a>(
        &'a mut self,
        codec: D,
        message: &'a D::Encode,
    ) -> impl Fiber<'d, Output = Result<(), error::Error>> + 'a
    where
        'd: 'a,
    {
        Write {
            cap: Some(self),
            codec,
            message,
            slot: queue::Registration::new(),
        }
    }

    fn try_write<C: crate::Codec>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        codec: &mut C,
        message: &C::Encode,
    ) -> task::Poll<Result<(), error::Error>> {
        let stream = self
            .call
            .as_ref()
            .ok_or_else(|| {
                error::Error::Protocol(crate::Status::new(crate::Code::Internal, K::CONSUMED))
            })?
            .0;
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        shared.drain(state);
        let active = state.phase.writing(self.connection)?;
        let result = active.session.reserve(codec, message).map(|payload| {
            active.session.send(
                &mut state.input,
                stream,
                payload?,
                Boundary::More,
                &shared.completion_waiters,
            )
        });
        active.admit(shared, result)
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, K, const SEND: bool, ID: Identity>
    Call<'app, 'life, 'd, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(in crate::client::manifold) fn poll_receive<'target, D>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        wait: Wait<'_, 'target, 'd>,
        decoder: D,
    ) -> task::Poll<Result<Delivery<'app, 'd, P, K::Output>, error::Error>>
    where
        'life: 'target,
        K: Consume<'d, D>,
    {
        let Some((_, key)) = self.call else {
            return task::Poll::Ready(Err(error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                K::consumed::<SEND>(),
            ))));
        };
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        shared.drain(state);
        let pending = 'pending: {
            let active = state.phase.receiving(self.connection)?;
            let value = {
                let result = if active
                    .as_ref()
                    .is_some_and(|entry| entry.0 == &self.connection)
                {
                    key.poll::<true>(&mut state.input, &shared.completion_waiters)
                } else {
                    key.poll::<false>(&mut state.input, &shared.completion_waiters)
                };
                match result {
                    Ok(receive::Progress::Ready(response)) => {
                        K::consume(response, &mut self.call, decoder)
                    }
                    Ok(receive::Progress::Pending(slot)) => {
                        if let Some((_, active)) = active {
                            active.ready.wake();
                        }
                        break 'pending slot;
                    }
                    Ok(receive::Progress::Disconnected) => {
                        return task::Poll::Ready(Err(error::Error::Disconnected(
                            close::Reason::Remote,
                        )));
                    }
                    Ok(receive::Progress::Missing) => {
                        return task::Poll::Ready(Err(state.phase.missing(self.connection)));
                    }
                    Err(status) => {
                        if let Some((_, active)) = active {
                            active.ready.wake();
                        }
                        return task::Poll::Ready(Err(error::Error::Protocol(status)));
                    }
                }
            };
            if let Some((_, active)) = active {
                active
                    .session
                    .refill(&mut state.input, &shared.completion_waiters);
                active.ready.wake();
            }
            return task::Poll::Ready(Ok(Delivery::new(value?, &shared.cancels.ready, self.bound)));
        };
        if let Some(error) = state.terminal() {
            return task::Poll::Ready(Err(error));
        }
        if let Some((lease, wake)) = wait {
            pending
                .try_keep(lease, wake)
                .map_err(error::Error::Completion)?;
        }
        task::Poll::Pending
    }
}

impl<'app, 'd, P: ?Sized + 'app, K, ID: Identity> Call<'app, '_, 'd, P, K, true, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    fn poll_finish(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> task::Poll<Result<(), error::Error>> {
        let Some((stream, _)) = self.call.as_ref() else {
            return task::Poll::Pending;
        };
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        shared.drain(state);
        let result = match state.phase.writing(self.connection) {
            Ok(active) => {
                let result =
                    active
                        .session
                        .finish(&mut state.input, *stream, &shared.completion_waiters);
                active.ready.wake();
                if shared.sender_waiters.has_waiters() {
                    shared.publish(active.session.egress.available());
                }
                result.map_err(error::Error::Protocol)
            }
            Err(error) => {
                state.signal(self.connection);
                Err(error)
            }
        };
        if result.is_err()
            && let Some(target) = sealed::release(self)
        {
            target.wake();
        }
        task::Poll::Ready(result)
    }
}

mod delivery;
mod recv;
mod write;

pub use delivery::Delivery;
use recv::Recv;
use write::Write;

/// Registration stores the wake target without changing the admission result.
pub(super) fn poll_sender<'target, 'life, 'd, T, ID: Identity>(
    port: &'life channel::Port<'d, ID>,
    wake: &wake::Waker<'d>,
    lease: &mut queue::Registration<'target, 'd, Fixed<1>>,
    result: task::Poll<Result<T, error::Error>>,
) -> task::Poll<Result<T, error::Error>>
where
    'life: 'target,
    'd: 'target,
{
    if result.is_pending() {
        lease
            .try_register::<0>(&port.shared.sender_waiters, wake)
            .map_err(error::Error::Sender)?;
    }
    result
}

impl<'app, 'd, P: ?Sized + 'app, ID: Identity> Call<'app, '_, 'd, P, receive::UnaryKey, false, ID> {
    pub fn try_poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> task::Poll<Result<Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>> {
        self.poll_receive(token, None, ())
    }

    pub fn recv_raw(
        &mut self,
    ) -> impl Fiber<
        'd,
        Output = Result<Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>,
    > + '_ {
        Recv::new(self, ())
    }
}

impl<'app, 'life, 'd, P: ?Sized + 'app, ID: Identity>
    Call<'app, 'life, 'd, P, receive::StreamKey, true, ID>
{
    pub fn split(mut self) -> Result<Halves<'app, 'life, 'd, P, ID>, error::Error> {
        let (stream, reply) = self.call.take().ok_or_else(|| {
            error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                crate::Reason::BidiConsumed,
            ))
        })?;
        Ok((
            Call {
                port: self.port,
                connection: self.connection,
                bound: self.bound,
                call: Some((stream, ())),
            },
            Call {
                port: self.port,
                connection: self.connection,
                bound: self.bound,
                call: Some((stream, reply)),
            },
        ))
    }
}

/// Client-streaming request capability.
impl<'app, 'd, P: ?Sized + 'app, ID: Identity> Call<'app, '_, 'd, P, receive::UnaryKey, true, ID> {
    /// Sends immediately, returning the admission error if capacity is unavailable.
    pub fn try_send<C: crate::Codec>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        codec: &mut C,
        message: &C::Encode,
    ) -> Result<(), error::Error> {
        match self.try_write(token, codec, message)? {
            task::Poll::Ready(()) => Ok(()),
            task::Poll::Pending => Err(error::Error::Protocol(crate::Status::new(
                crate::Code::ResourceExhausted,
                crate::Reason::RequestOwners,
            ))),
        }
    }

    pub fn finish<'a, D: crate::Codec + 'a>(
        self,
        codec: D,
    ) -> impl Fiber<'d, Output = Result<Delivery<'app, 'd, P, D::Decode<'d>>, error::Error>> + 'a
    where
        'd: 'a,
        Self: 'a,
    {
        Finish {
            call: Some(self),
            codec,
            response: None,
        }
    }
}

#[pin_project::pin_project]
struct Finish<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec> {
    call: Option<Call<'app, 'life, 'd, P, receive::UnaryKey, true, ID>>,
    codec: D,
    response: Option<table::Registration<'life, 'd>>,
}

impl<'app, 'd, P: ?Sized + 'app, ID: Identity, D: crate::Codec> Fiber<'d>
    for Finish<'app, '_, 'd, P, ID, D>
{
    type Output = Result<Delivery<'app, 'd, P, D::Decode<'d>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let Some(owner) = this.call.as_mut() else {
            return task::Poll::Ready(Err(error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                crate::Reason::RequestConsumed,
            ))));
        };
        let wake = context.completion();
        let driver = context.driver();
        let token = driver.state_token();
        if this.response.is_none()
            && let Err(error) = task::ready!(owner.poll_finish(token))
        {
            *this.call = None;
            return task::Poll::Ready(Err(error));
        }
        let result = owner.poll_receive(token, Some((&mut *this.response, &wake)), this.codec);
        if result.is_ready() {
            *this.call = None;
            *this.response = None;
        }
        result
    }
}
