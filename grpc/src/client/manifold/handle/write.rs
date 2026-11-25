use std::task;
use dope::core::driver::{route::Identity, schedule::ready::wake::queue};
use dope_fiber::{abi, context};
use o3::depot::queue::resident::Fixed;

use crate::client::manifold::{error, handle, ops::{cancels, send}};

#[pin_project::pin_project(PinnedDrop)]
pub(super) struct Write<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, U, D: crate::Codec, ID: Identity> {
    pub(super) scope: Option<handle::Scope<'app, 'life, 'd, P, ID>>,
    pub(super) stream: &'a mut Option<cancels::Registered<U>>,
    pub(super) codec: D,
    pub(super) message: &'a D::Encode,
    pub(super) slot: queue::Registration<'life, 'd, Fixed<1>>,
}

#[pin_project::pinned_drop]
impl<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, U, D: crate::Codec, ID: Identity> PinnedDrop
    for Write<'a, 'app, 'life, 'd, P, U, D, ID>
{
    fn drop(self: std::pin::Pin<&mut Self>) {
        let this = self.project();
        if let Some(scope) = this.scope {
            scope.port.shared.sender_waiters.cancel(this.slot);
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, U: send::Upload<'d>, D: crate::Codec, ID: Identity>
    abi::Fiber<'d> for Write<'_, 'app, 'life, 'd, P, U, D, ID>
{
    type Output = Result<(), error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.project();
        let Some(owner) = this.scope.as_ref() else {
            return task::Poll::Pending;
        };
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
        let result = match this.stream.as_mut() {
            Some(stream) => handle::poll_sender(
                owner.port, &wake, this.slot,
                owner.try_send(driver.state_token(), stream, this.codec, this.message),
            ),
            None => task::Poll::Ready(Err(U::consumed())),
        };
        if result.is_ready() {
            this.slot.clear();
            *this.scope = None;
        }
        result
    }
}
