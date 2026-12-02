use dope::core::driver::{route::Identity, schedule::ready::wake::queue};
use dope::core::executor::task::{Fiber, context};
use o3::depot::queue::resident::Fixed;
use sark_h2::stream;
use std::task;

use crate::client::manifold::{
    error, handle,
    ops::{Upload, cancels},
};

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Write<
    'a,
    'app,
    'life,
    'd: 'app,
    P: ?Sized + 'app,
    K,
    D: crate::Codec,
    ID: Identity,
> where
    cancels::Key: From<(stream::Key, K)>,
{
    pub(super) cap: Option<&'a mut handle::Call<'app, 'life, 'd, P, K, true, ID>>,
    pub(super) codec: D,
    pub(super) message: &'a D::Encode,
    pub(super) slot: queue::Registration<'life, 'd, Fixed<1>>,
}

#[pin_project::pinned_drop]
impl<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, K, D: crate::Codec, ID: Identity> PinnedDrop
    for Write<'a, 'app, 'life, 'd, P, K, D, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    fn drop(self: std::pin::Pin<&mut Self>) {
        let this = self.project();
        if let Some(call) = this.cap {
            call.port.shared.sender_waiters.cancel(this.slot);
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, K: Upload, D: crate::Codec, ID: Identity> Fiber<'d>
    for Write<'_, 'app, 'life, 'd, P, K, D, ID>
where
    cancels::Key: From<(stream::Key, K)>,
{
    type Output = Result<(), error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.project();
        let Some(owner) = this.cap.as_deref_mut() else {
            return task::Poll::Pending;
        };
        let wake = context.completion();
        let driver = context.driver();
        let result = handle::poll_sender(
            owner.port,
            &wake,
            this.slot,
            owner.try_write(driver.state_token(), this.codec, this.message),
        );
        if result.is_ready() {
            this.slot.clear();
            *this.cap = None;
        }
        result
    }
}
