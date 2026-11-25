use core::{pin, task};

use dope::core::driver::{
    route::Identity,
    schedule::ready::wake::{queue, table},
};
use dope_fiber::{abi, context};
use o3::{buffer::resident, depot::queue::resident::Fixed};

use crate::{
    client::{
        manifold::{channel::Handle, error, handle},
        receive::{self, Unary as _},
    },
    metadata,
};

enum Phase<'target, 'app, 'life, 'd: 'app, P: ?Sized + 'app, M, ID: Identity> {
    Starting {
        handle: Handle<'app, 'life, 'd, P, ID>,
        path: &'target [u8],
        target: Option<&'target [u8]>,
        metadata: &'target metadata::Metadata,
        message: &'target M,
        lease: queue::Registration<'life, 'd, Fixed<1>>,
    },
    Calling {
        call: handle::Unary<'app, 'life, 'd, P, ID>,
        lease: table::Registration<'life, 'd>,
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
impl<'target, 'app, 'life, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity> PinnedDrop
    for Unary<'target, 'app, 'life, 'd, P, D, ID>
where
    'd: 'app + 'target,
{
    fn drop(self: pin::Pin<&mut Self>) {
        if let Phase::Starting { handle, lease, .. } = self.project().phase {
            handle.port.shared.sender_waiters.cancel(lease);
        }
    }
}

impl<'target, 'app, 'life, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity>
    Unary<'target, 'app, 'life, 'd, P, D, ID>
where
    'd: 'app + 'target,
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

impl<'target, 'app, 'life, 'd, P: ?Sized + 'app, D: crate::Codec, ID: Identity> abi::Fiber<'d>
    for Unary<'target, 'app, 'life, 'd, P, D, ID>
where
    'd: 'app + 'target,
{
    type Output =
        Result<handle::Delivery<'app, 'd, P, D::Owned<resident::Shared<'d>>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.get_mut();
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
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
                    let result = handle::poll_sender(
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
                    );
                    match result {
                        task::Poll::Ready(Ok(started)) => {
                            lease.clear();
                            this.phase = Phase::Calling {
                                call: started,
                                lease: table::Registration::new(),
                            };
                        }
                        task::Poll::Ready(Err(error)) => {
                            lease.clear();
                            return task::Poll::Ready(Err(error));
                        }
                        task::Poll::Pending => return task::Poll::Pending,
                    }
                }
                Phase::Calling { call, lease } => {
                    let result = call.poll_with(token, &wake, lease);
                    if result.is_ready() {
                        lease.clear();
                    }
                    return match result {
                        task::Poll::Ready(Ok(value)) => task::Poll::Ready(
                            value
                                .into_decoded(&mut this.codec)
                                .map_err(error::Error::Protocol),
                        ),
                        task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
                        task::Poll::Pending => task::Poll::Pending,
                    };
                }
            }
        }
    }
}
