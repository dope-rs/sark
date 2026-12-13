use core::{
    pin::Pin,
    task::{Poll, ready},
};

use dope::core::driver::{
    Local,
    route::Identity,
    schedule::ready::wake::{Address, queue, table},
};
use o3::depot::queue::resident::Fixed;
use sark_core::manifold::client::Operation;

use crate::{
    client::{
        manifold::{channel::Handle, error, handle},
        receive,
    },
    metadata,
};

enum Phase<'target, 'app, 'life, 'd: 'app, P: ?Sized + 'app, M: ?Sized, ID: Identity> {
    Starting {
        handle: Handle<'app, 'life, 'd, P, ID>,
        path: &'target [u8],
        target: Option<&'target [u8]>,
        metadata: &'target metadata::Metadata,
        message: &'target M,
        lease: queue::Registration<'life, 'd, Fixed<1>>,
    },
    Calling {
        call: handle::Call<'app, 'life, 'd, P, receive::UnaryKey, false, ID>,
        lease: Option<table::Registration<'life, 'd>>,
    },
}

#[doc(hidden)]
#[pin_project::pin_project(PinnedDrop)]
pub struct Unary<'target, 'app, 'life, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity>
where
    'd: 'app + 'target,
{
    codec: D,
    phase: Phase<'target, 'app, 'life, 'd, P, D::Encode, ID>,
}

#[pin_project::pinned_drop]
impl<'app, P: ?Sized + 'app, D: crate::Codec, ID: Identity> PinnedDrop
    for Unary<'_, 'app, '_, '_, P, D, ID>
{
    fn drop(self: Pin<&mut Self>) {
        if let Phase::Starting { handle, lease, .. } = self.project().phase {
            handle.port.shared.sender_waiters.cancel(lease);
        }
    }
}

impl<'target, 'app, 'life, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity>
    Unary<'target, 'app, 'life, 'd, P, D, ID>
{
    pub(super) fn new(
        handle: Handle<'app, 'life, 'd, P, ID>,
        path: &'target [u8],
        target: Option<&'target [u8]>,
        metadata: &'target metadata::Metadata,
        codec: D,
        message: &'target D::Encode,
    ) -> Self {
        Self {
            codec,
            phase: Phase::Starting {
                handle,
                path,
                target,
                metadata,
                message,
                lease: queue::Registration::new(),
            },
        }
    }
}

impl<'app, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity> Operation<'d>
    for Unary<'_, 'app, '_, 'd, P, D, ID>
{
    type Output = Result<handle::Delivery<'app, 'd, P, D::Decode<'d>>, error::Error>;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let token = driver.state_token();
        loop {
            match &mut this.phase {
                Phase::Starting {
                    handle,
                    path,
                    target,
                    metadata,
                    message,
                    lease,
                } => {
                    let started = ready!(handle::poll_sender(
                        handle.port,
                        &wake,
                        lease,
                        handle.try_start::<receive::UnaryKey, _>(
                            token,
                            path,
                            *target,
                            metadata,
                            &mut this.codec,
                            message,
                        ),
                    ));
                    lease.clear();
                    this.phase = Phase::Calling {
                        call: started?,
                        lease: None,
                    };
                }
                Phase::Calling { call, lease } => {
                    let result = call.poll_receive(token, lease, &wake, &mut this.codec);
                    if result.is_ready() {
                        *lease = None;
                    }
                    return result;
                }
            }
        }
    }
}
