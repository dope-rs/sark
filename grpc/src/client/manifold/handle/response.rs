use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::{self, table},
};
use o3::{base::cell::region, buffer::resident};

use crate::{
    Reason,
    client::{
        call::response,
        manifold::{error, handle},
        receive,
    },
};

pub type Response<'app, 'life, 'd, P, ID = KeyTag<0>> =
    handle::Call<'app, 'life, 'd, P, response::Stream<'d>, ID>;

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> handle::Completion<'life, 'd>
    for Response<'app, 'life, 'd, P, ID>
{
    type Output = handle::Delivery<'app, 'd, P, receive::Response<resident::Shared<'d>>>;

    fn poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        lease: &mut table::Registration<'life, 'd>,
        wake: &wake::Waker<'d>,
    ) -> Result<Option<Self::Output>, error::Error> {
        let stream = self.call.as_ref().ok_or_else(|| {
            error::Error::Protocol(crate::Status::new(
                crate::Code::Internal,
                Reason::ResponseCancelled,
            ))
        })?;
        self.scope.poll_response(token, stream, Some((lease, wake)))
    }
}
