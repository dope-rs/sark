use dope::core::driver::{route::Identity, schedule::ready::wake::table};
use dope::core::executor::task::{Fiber, context};
use std::task;

use crate::client::{
    manifold::{error, handle},
    receive,
};

#[pin_project::pin_project]
pub(super) struct Recv<
    'a,
    'app,
    'life,
    'd: 'app,
    P: ?Sized + 'app,
    const SEND: bool,
    ID: Identity,
    D,
> {
    pub(super) cap: Option<&'a mut handle::Call<'app, 'life, 'd, P, receive::StreamKey, SEND, ID>>,
    pub(super) codec: D,
    pub(super) slot: table::Registration<'life, 'd>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, const SEND: bool, ID: Identity, D: crate::Codec>
    Fiber<'d> for Recv<'_, 'app, 'life, 'd, P, SEND, ID, D>
{
    type Output =
        Result<handle::Delivery<'app, 'd, P, receive::Decoded<D::Owned<'d>>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.completion();
        let driver = context.driver();
        let token = driver.state_token();
        let Some(cap) = this.cap.as_deref_mut() else {
            return task::Poll::Pending;
        };
        let result = match cap.call {
            Some((_, key)) => match cap.poll_receive(token, key, Some((&mut this.slot, &wake)), ())
            {
                task::Poll::Ready(Ok(event)) => task::Poll::Ready(
                    event
                        .into_decoded(&mut this.codec)
                        .map_err(error::Error::Protocol),
                ),
                task::Poll::Pending => task::Poll::Pending,
                task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
            },
            None => task::Poll::Ready(Err(error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                if SEND {
                    crate::Reason::BidiConsumed
                } else {
                    crate::Reason::ResponseCancelled
                },
            )))),
        };
        if result.is_ready() {
            this.slot.clear();
            this.cap = None;
        }
        result
    }
}
