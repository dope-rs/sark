use std::{
    pin::Pin,
    task::{Poll, ready},
};

use dope::core::driver::{
    Local,
    route::Identity,
    schedule::ready::wake::{Address, table},
};
use sark_core::manifold::client::Operation;

use crate::client::{
    manifold::{error, handle, ops::cancels},
    receive,
    state::ticket::Consume,
};

#[pin_project::pin_project]
pub(super) struct Recv<'a, 'd, C, D> {
    cap: Option<&'a mut C>,
    codec: D,
    slot: Option<table::Registration<'a, 'd>>,
}

impl<'a, C, D> Recv<'a, '_, C, D> {
    pub(super) fn new(cap: &'a mut C, codec: D) -> Self {
        Self {
            cap: Some(cap),
            codec,
            slot: None,
        }
    }

    fn complete(&mut self) {
        self.slot = None;
        self.cap = None;
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app, K: Consume<'d>, const SEND: bool, ID: Identity, D>
    Recv<'_, 'd, handle::Call<'app, '_, 'd, P, K, SEND, ID>, D>
where
    cancels::Key: From<(crate::Key, K)>,
{
    fn poll_raw(
        &mut self,
        driver: &mut Local<'d>,
        wake: &Address<'d>,
    ) -> Poll<Result<handle::Delivery<'app, 'd, P, K::Output>, error::Error>> {
        let Some(cap) = self.cap.as_deref_mut() else {
            return Poll::Pending;
        };
        cap.poll_receive(driver.state_token(), &mut self.slot, wake, ())
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app, ID: Identity> Operation<'d>
    for Recv<'_, 'd, handle::Call<'app, '_, 'd, P, receive::UnaryKey, false, ID>, ()>
{
    type Output = Result<handle::Delivery<'app, 'd, P, receive::UnaryResult<'d>>, error::Error>;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let result = ready!(this.poll_raw(driver, &wake));
        this.complete();
        Poll::Ready(result)
    }
}

impl<'app, 'd: 'app, P: ?Sized + 'app, const SEND: bool, ID: Identity, D: crate::Codec>
    Operation<'d> for Recv<'_, 'd, handle::Call<'app, '_, 'd, P, receive::StreamKey, SEND, ID>, D>
{
    type Output =
        Result<handle::Delivery<'app, 'd, P, receive::Decoded<D::Decode<'d>>>, error::Error>;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let result = match ready!(this.poll_raw(driver, &wake)) {
            Ok(event) => event
                .into_decoded(&mut this.codec)
                .map_err(error::Error::Protocol),
            Err(error) => Err(error),
        };
        this.complete();
        Poll::Ready(result)
    }
}
