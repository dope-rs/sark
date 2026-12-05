use std::task;

use dope::core::driver::{route::Identity, schedule::ready::wake::table};
use dope::core::executor::task::{Fiber, context};
use sark_h2::stream;

use crate::client::{
    manifold::{error, handle, ops::cancels},
    receive,
    state::ticket::Consume,
};

#[pin_project::pin_project]
pub(super) struct Recv<'a, 'd, C, D> {
    cap: Option<&'a mut C>,
    codec: D,
    slot: table::Registration<'a, 'd>,
}

impl<'a, 'd, C, D> Recv<'a, 'd, C, D> {
    pub(super) fn new(cap: &'a mut C, codec: D) -> Self {
        Self {
            cap: Some(cap),
            codec,
            slot: table::Registration::new(),
        }
    }

    fn complete(&mut self) {
        self.slot.clear();
        self.cap = None;
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K: Consume<'d>, const SEND: bool, ID: Identity, D>
    Recv<'_, 'd, handle::Call<'app, 'life, 'd, P, K, SEND, ID>, D>
where
    cancels::Key: From<(stream::Key, K)>,
{
    fn poll_raw(
        &mut self,
        context: &mut context::Context<'_, 'd>,
    ) -> task::Poll<Result<handle::Delivery<'app, 'd, P, K::Output>, error::Error>> {
        let Some(cap) = self.cap.as_deref_mut() else {
            return task::Poll::Pending;
        };
        let wake = context.completion();
        cap.poll_receive(
            context.driver().state_token(),
            Some((&mut self.slot, &wake)),
            (),
        )
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Fiber<'d>
    for Recv<'_, 'd, handle::Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>, ()>
{
    type Output = Result<handle::Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let task::Poll::Ready(result) = this.poll_raw(context) else {
            return task::Poll::Pending;
        };
        this.complete();
        task::Poll::Ready(result)
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, const SEND: bool, ID: Identity, D: crate::Codec>
    Fiber<'d> for Recv<'_, 'd, handle::Call<'app, 'life, 'd, P, receive::StreamKey, SEND, ID>, D>
{
    type Output =
        Result<handle::Delivery<'app, 'd, P, receive::Decoded<D::Owned<'d>>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let result = match this.poll_raw(context) {
            task::Poll::Ready(Ok(event)) => event
                .into_decoded(&mut this.codec)
                .map_err(error::Error::Protocol),
            task::Poll::Ready(Err(error)) => Err(error),
            task::Poll::Pending => return task::Poll::Pending,
        };
        this.complete();
        task::Poll::Ready(result)
    }
}
