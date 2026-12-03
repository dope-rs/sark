use std::task;

use dope::core::executor::task::{Fiber, context};
use dope::{
    core::client,
    core::driver::{
        route::Identity,
        schedule::ready::wake::{self, queue, table},
    },
    manifold::client::conn,
};
use o3::{
    base::{cell::region, num::bounded},
    depot::{self, queue::resident::Fixed},
};
use sark_h2::stream;

use crate::client::{
    manifold::{
        channel,
        conn::{Phase, State},
        error,
        ops::{Upload, cancels},
    },
    receive,
    state::ticket::{Consume, Ticket},
};

type Wait<'a, 'target, 'd> = Option<(
    &'a mut table::Registration<'target, 'd>,
    &'a wake::Waker<'d>,
)>;

#[must_use]
pub struct Call<'app, 'life, 'd: 'app, P: ?Sized + 'app, K, const SEND: bool, ID: Identity>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(super) port: &'life channel::Port<'d, ID>,
    pub(super) connection: conn::Id<'d, ID>,
    pub(in crate::client::manifold) bound: client::Bound<'app, 'd, P>,
    pub(super) call: Option<(stream::Key, K)>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K, const SEND: bool, ID: Identity> Drop
    for Call<'app, 'life, 'd, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    fn drop(&mut self) {
        if let Some(call) = self.call.take() {
            let stream = call.0;
            self.port
                .shared
                .cancels
                .push(self.connection, call.into(), stream);
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K: Copy, const SEND: bool, ID: Identity>
    Call<'app, 'life, 'd, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(in crate::client::manifold) fn new(
        handle: channel::Handle<'app, 'life, 'd, P, ID>,
        state: &mut State<'d, ID>,
        conn: conn::Id<'d, ID>,
        call: (stream::Key, K),
    ) -> Self {
        handle
            .port
            .shared
            .register(state, conn, call.into(), call.0);
        Self {
            port: handle.port,
            connection: conn,
            bound: handle.bound,
            call: Some(call),
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, const SEND: bool, ID: Identity>
    Call<'app, 'life, 'd, P, receive::StreamKey, SEND, ID>
{
    pub fn recv<'a, D: crate::Codec + 'a>(
        &'a mut self,
        codec: D,
    ) -> impl Fiber<
        'd,
        Output = Result<Delivery<'app, 'd, P, receive::Decoded<D::Owned<'d>>>, error::Error>,
    > + 'a
    where
        'd: 'a,
    {
        Recv {
            cap: Some(self),
            codec,
            slot: table::Registration::new(),
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K: Ticket<'d> + Unpin, ID: Identity> Fiber<'d>
    for Call<'app, 'life, 'd, P, K, true, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    type Output = Result<Call<'app, 'life, 'd, P, K, false, ID>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        match this.poll_finish(context.driver().state_token()) {
            task::Poll::Ready(Ok(call)) => task::Poll::Ready(Ok(Call {
                port: this.port,
                connection: this.connection,
                bound: this.bound,
                call: Some(call),
            })),
            task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
            task::Poll::Pending => task::Poll::Pending,
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Fiber<'d>
    for Call<'app, 'life, 'd, P, (), true, ID>
{
    type Output = Result<(), error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        match this.get_mut().poll_finish(context.driver().state_token()) {
            task::Poll::Ready(Ok(_)) => task::Poll::Ready(Ok(())),
            task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
            task::Poll::Pending => task::Poll::Pending,
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K: Upload, ID: Identity>
    Call<'app, 'life, 'd, P, K, true, ID>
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
        let active = state.active_mut(self.connection)?;
        let result = active
            .session
            .send(stream, codec, message, &shared.completion_waiters);
        active.admit(shared, result)
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K, const SEND: bool, ID: Identity>
    Call<'app, 'life, 'd, P, K, SEND, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(in crate::client::manifold) fn poll_receive<'target, D>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        key: K,
        wait: Wait<'_, 'target, 'd>,
        decoder: D,
    ) -> task::Poll<Result<Delivery<'app, 'd, P, K::Output>, error::Error>>
    where
        'life: 'target,
        K: Consume<'d, D>,
    {
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        shared.drain(state);
        let index = 'pending: {
            let active = state.active_mut(self.connection)?;
            let ready = active.ready;
            let response = match key.poll(
                &mut active.session.ingress.claims,
                &mut active.session.ingress.fault,
            ) {
                Err(status) => {
                    ready.wake();
                    return task::Poll::Ready(Err(error::Error::Protocol(status)));
                }
                Ok(receive::Progress::Ready(response)) => response,
                Ok(receive::Progress::Pending(index)) => {
                    if let Some(status) = active.session.ingress.fault.take() {
                        let status = status.take().0;
                        ready.wake();
                        return task::Poll::Ready(Err(error::Error::Protocol(status)));
                    }
                    ready.wake();
                    break 'pending index;
                }
            };
            let value = K::consume(response, &mut self.call, decoder);
            active.session.refill(&shared.completion_waiters);
            ready.wake();
            return task::Poll::Ready(Ok(Delivery::new(value?, ready, self.bound)));
        };
        if let Some(error) = state.terminal() {
            return task::Poll::Ready(Err(error));
        }
        if let Some((lease, wake)) = wait {
            // SAFETY: this index comes from this Shared's Claims poll.
            unsafe {
                table::Table::try_keep(
                    depot::raw::Proof::new((
                        &shared.completion_waiters,
                        bounded::raw::U32::<0, { u32::MAX - 1 }>::from_proven(index.index() as u32)
                            .into(),
                    )),
                    lease,
                    wake,
                )
            }
            .map_err(error::Error::Completion)?;
        }
        task::Poll::Pending
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K, ID: Identity> Call<'app, 'life, 'd, P, K, true, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(in crate::client::manifold) fn poll_finish(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> task::Poll<Result<(stream::Key, K), error::Error>> {
        let Some(stream) = self.call.take() else {
            return task::Poll::Pending;
        };
        let shared = &self.port.shared;
        let state = token.borrow_mut(&shared.state);
        shared.drain(state);
        {
            match &mut **state {
                Phase::Active { active, .. } => {
                    if active.connection() != self.connection {
                        if shared.sender_waiters.has_waiters() {
                            shared.publish(active.session.egress.available());
                        }
                        return task::Poll::Ready(Err(error::Error::StaleCapability));
                    }
                    let result = active.session.finish(stream.0, &shared.completion_waiters);
                    active.ready.wake();
                    if shared.sender_waiters.has_waiters() {
                        shared.publish(active.session.egress.available());
                    }
                    result?;
                    task::Poll::Ready(Ok(stream))
                }
                Phase::Retired { active, terminal } => {
                    let error = Phase::<ID>::take(terminal).unwrap_or(error::Error::NotConnected);
                    if active.connection() == self.connection {
                        active.ready.wake();
                    }
                    task::Poll::Ready(Err(error))
                }
                Phase::Vacant(terminal) => task::Poll::Ready(Err(
                    Phase::<ID>::take(terminal).unwrap_or(error::Error::NotConnected)
                )),
            }
        }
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
        port.shared
            .sender_waiters
            .try_register::<0>(lease, wake)
            .map_err(error::Error::Sender)?;
    }
    result
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>
{
    pub fn try_poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> task::Poll<Result<Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>> {
        self.poll_with(token, None, ())
    }

    pub fn recv_raw(
        &mut self,
    ) -> impl Fiber<
        'd,
        Output = Result<Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>,
    > + '_ {
        Read {
            call: Some(self),
            slot: table::Registration::new(),
        }
    }

    pub(in crate::client::manifold) fn poll_with<'target, D>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        wait: Wait<'_, 'target, 'd>,
        decoder: D,
    ) -> task::Poll<
        Result<Delivery<'app, 'd, P, <receive::UnaryKey as Consume<'d, D>>::Output>, error::Error>,
    >
    where
        'life: 'target,
        receive::UnaryKey: Consume<'d, D>,
    {
        let Some((_, key)) = self.call.as_ref() else {
            return task::Poll::Ready(Err(error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                crate::Reason::UnaryConsumed,
            ))));
        };
        let key = *key;
        self.poll_receive(token, key, wait, decoder)
    }
}

struct Read<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> {
    call: Option<&'a mut Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>>,
    slot: table::Registration<'life, 'd>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Fiber<'d>
    for Read<'_, 'app, 'life, 'd, P, ID>
{
    type Output = Result<Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let Some(owner) = this.call.as_deref_mut() else {
            return task::Poll::Pending;
        };
        let wake = context.completion();
        let driver = context.driver();
        let result = owner.poll_with(driver.state_token(), Some((&mut this.slot, &wake)), ());
        if result.is_ready() {
            this.slot.clear();
            this.call = None;
        }
        result
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    Call<'app, 'life, 'd, P, receive::StreamKey, true, ID>
{
    pub fn split(
        mut self,
    ) -> Result<
        (
            Call<'app, 'life, 'd, P, (), true, ID>,
            Call<'app, 'life, 'd, P, receive::StreamKey, false, ID>,
        ),
        error::Error,
    > {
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
impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    Call<'app, 'life, 'd, P, receive::UnaryKey, true, ID>
{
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
    ) -> impl Fiber<'d, Output = Result<Delivery<'app, 'd, P, D::Owned<'d>>, error::Error>> + 'a
    where
        'd: 'a,
        Self: 'a,
    {
        Finish {
            phase: Step::Request(self),
            codec,
            slot: table::Registration::new(),
        }
    }
}

enum Step<S, U> {
    Request(S),
    Response(U),
    Done,
}

#[pin_project::pin_project]
struct Finish<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec> {
    phase: Step<
        Call<'app, 'life, 'd, P, receive::UnaryKey, true, ID>,
        Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>,
    >,
    codec: D,
    slot: table::Registration<'life, 'd>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec> Fiber<'d>
    for Finish<'app, 'life, 'd, P, ID, D>
{
    type Output = Result<Delivery<'app, 'd, P, D::Owned<'d>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let wake = context.completion();
        let driver = context.driver();
        let token = driver.state_token();
        loop {
            let output = match this.phase {
                Step::Request(stream) => match stream.poll_finish(token) {
                    task::Poll::Ready(Ok(call)) => {
                        *this.phase = Step::Response(Call {
                            port: stream.port,
                            connection: stream.connection,
                            bound: stream.bound,
                            call: Some(call),
                        });
                        continue;
                    }
                    task::Poll::Ready(Err(error)) => Err(error),
                    task::Poll::Pending => return task::Poll::Pending,
                },
                Step::Response(call) => {
                    match call.poll_with(token, Some((this.slot, &wake)), this.codec) {
                        task::Poll::Ready(Ok(result)) => Ok(result),
                        task::Poll::Ready(Err(error)) => Err(error),
                        task::Poll::Pending => return task::Poll::Pending,
                    }
                }
                Step::Done => Err(error::Error::Protocol(crate::Status::new(
                    crate::Code::Internal,
                    crate::Reason::RequestConsumed,
                ))),
            };
            *this.phase = Step::Done;
            this.slot.clear();
            return task::Poll::Ready(output);
        }
    }
}
