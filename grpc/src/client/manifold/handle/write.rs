use dope::core::driver::{
    Local,
    route::Identity,
    schedule::ready::wake::{Address, queue},
};
use o3::depot::queue::resident::Fixed;
use sark_core::manifold::client::Operation;

use std::{pin::Pin, task::Poll};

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
    cancels::Key: From<(crate::Key, K)>,
{
    pub(super) cap: Option<&'a mut handle::Call<'app, 'life, 'd, P, K, true, ID>>,
    pub(super) codec: D,
    pub(super) message: &'a D::Encode,
    pub(super) slot: queue::Registration<'life, 'd, Fixed<1>>,
}

#[pin_project::pinned_drop]
impl<'app, P: ?Sized + 'app, K, D: crate::Codec, ID: Identity> PinnedDrop
    for Write<'_, 'app, '_, '_, P, K, D, ID>
where
    cancels::Key: From<(crate::Key, K)>,
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let Some(call) = this.cap {
            call.port.shared.sender_waiters.cancel(this.slot);
        }
    }
}

impl<'app, 'd, P: ?Sized + 'app, K: Upload, D: crate::Codec, ID: Identity> Operation<'d>
    for Write<'_, 'app, '_, 'd, P, K, D, ID>
where
    cancels::Key: From<(crate::Key, K)>,
{
    type Output = Result<(), error::Error>;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output> {
        let this = self.project();
        let Some(owner) = this.cap.as_deref_mut() else {
            return Poll::Pending;
        };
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
