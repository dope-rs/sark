//! One client-streaming request capability.
use std::task;

use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::table,
};
use dope_fiber::{abi, context};
use o3::{base::cell::region, buffer::resident};

use crate::client::{
    call::{self, request},
    manifold::{
        error, handle,
        ops::send::Upload as _,
    },
    receive::Unary as _,
};

pub type Stream<'app, 'life, 'd, P, ID = KeyTag<0>> =
    handle::Call<'app, 'life, 'd, P, request::Stream<'d>, ID>;

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Stream<'app, 'life, 'd, P, ID> {
    /// Sends immediately, returning the admission error if capacity is unavailable.
    pub fn try_send<C: crate::Codec>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        codec: &mut C,
        message: &C::Encode,
    ) -> Result<(), error::Error> {
        let stream = self.call.as_mut().ok_or_else(request::Stream::<'d, crate::client::receive::UnaryKey>::consumed)?;
        match self.scope.try_send(token, stream, codec, message)? {
            task::Poll::Ready(()) => Ok(()),
            task::Poll::Pending => Err(error::Error::Protocol(call::Admission::<()>::reject())),
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Stream<'app, 'life, 'd, P, ID>
{
    pub fn finish<'a, D: crate::Codec + 'a>(
        self, codec: D,
    ) -> impl abi::Fiber<'d, Output = Result<handle::Delivery<'app, 'd, P, D::Owned<resident::Shared<'d>>>, error::Error>> + 'a
    where 'd: 'a, Self: 'a {
        Finish {
            phase: Phase::Request(self),
            codec,
            slot: table::Registration::new(),
        }
    }
}

enum Phase<S, U> {
    Request(S),
    Response(U),
    Done,
}

#[pin_project::pin_project]
struct Finish<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec> {
    phase: Phase<Stream<'app, 'life, 'd, P, ID>, handle::Unary<'app, 'life, 'd, P, ID>>,
    codec: D,
    slot: table::Registration<'life, 'd>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity, D: crate::Codec> abi::Fiber<'d>
    for Finish<'app, 'life, 'd, P, ID, D>
{
    type Output = Result<handle::Delivery<'app, 'd, P, D::Owned<resident::Shared<'d>>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.project();
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
        let token = driver.state_token();
        loop {
            let output = match this.phase {
                Phase::Request(stream) => match stream.poll_finish(token) {
                    task::Poll::Ready(Ok(call)) => {
                        *this.phase = Phase::Response(call);
                        continue;
                    }
                    task::Poll::Ready(Err(error)) => Err(error),
                    task::Poll::Pending => return task::Poll::Pending,
                },
                Phase::Response(call) => match call.poll_with(token, &wake, this.slot) {
                    task::Poll::Ready(Ok(result)) => result.into_decoded(this.codec).map_err(error::Error::Protocol),
                    task::Poll::Ready(Err(error)) => Err(error),
                    task::Poll::Pending => return task::Poll::Pending,
                },
                Phase::Done => Err(request::Stream::<'d, crate::client::receive::UnaryKey>::consumed()),
            };
            *this.phase = Phase::Done;
            this.slot.clear();
            return task::Poll::Ready(output);
        }
    }
}
