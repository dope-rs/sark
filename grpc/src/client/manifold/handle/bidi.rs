use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::{self, table},
};
use o3::{base::cell::region, buffer::resident};

use crate::client::{
    call::bidi,
    manifold::{
        error, handle,
        ops::send::Upload as _,
    },
    receive,
};

pub type Bidi<'app, 'life, 'd, P, ID = KeyTag<0>> =
    handle::Call<'app, 'life, 'd, P, bidi::Stream<'d>, ID>;

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> handle::Completion<'life, 'd>
    for Bidi<'app, 'life, 'd, P, ID>
{
    type Output = handle::Delivery<'app, 'd, P, receive::Response<resident::Shared<'d>>>;

    fn poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        lease: &mut table::Registration<'life, 'd>,
        wake: &wake::Waker<'d>,
    ) -> Result<Option<Self::Output>, error::Error> {
        let stream = self.call.as_ref().ok_or_else(bidi::Stream::consumed)?;
        self.scope
            .poll_response(token, &stream.response, Some((lease, wake)))
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    Bidi<'app, 'life, 'd, P, ID>
{
    pub fn split(mut self) -> Result<(
        handle::Send<'app, 'life, 'd, P, ID>,
        handle::Response<'app, 'life, 'd, P, ID>,
    ), error::Error> {
        let stream = self.call.take().ok_or_else(bidi::Stream::consumed)?;
        let (send, response) = stream.split();
        Ok((
            handle::Send::new(self.scope, send),
            handle::Response::new(self.scope, response),
        ))
    }
}
