use std::task;

use dope::core::driver::{
    route::{Identity, KeyTag},
    schedule::ready::wake::{self, table},
};
use dope_fiber::{abi, context};
use o3::{base::cell::region, buffer::resident};

use crate::{
    Reason,
    client::{
        call::unary,
        manifold::{error, handle},
        receive,
    },
};

pub type Unary<'app, 'life, 'd, P, ID = KeyTag<0>> =
    handle::Call<'app, 'life, 'd, P, unary::Handle<'d>, ID>;

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> Unary<'app, 'life, 'd, P, ID> {
    pub fn try_poll(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> Result<
        Option<handle::Delivery<'app, 'd, P, receive::UnaryResult<resident::Shared<'d>>>>,
        error::Error,
    > {
        let call = self.call.as_ref().ok_or_else(Self::consumed)?;
        let result = self.scope.poll_unary(token, call, None)?;
        if result.is_some() {
            self.call = None;
        }
        Ok(result)
    }

    pub fn recv_raw(&mut self) -> impl abi::Fiber<'d, Output = Result<
        handle::Delivery<'app, 'd, P, receive::UnaryResult<resident::Shared<'d>>>,
        error::Error,
    >> + '_ {
        Recv { call: Some(self), slot: table::Registration::new() }
    }

    pub(in crate::client::manifold) fn poll_with<'target>(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        wake: &wake::Waker<'d>,
        lease: &mut table::Registration<'target, 'd>,
    ) -> task::Poll<
        Result<
            handle::Delivery<'app, 'd, P, receive::UnaryResult<resident::Shared<'d>>>,
            error::Error,
        >,
    >
    where
        'life: 'target,
    {
        let call = self.call.as_ref().ok_or_else(Self::consumed)?;
        match self.scope.poll_unary(token, call, Some((lease, wake)))? {
            Some(result) => {
                self.call = None;
                task::Poll::Ready(Ok(result))
            }
            None => task::Poll::Pending,
        }
    }

    fn consumed() -> error::Error {
        error::Error::Protocol(crate::Status::new(
            crate::Code::Internal,
            Reason::UnaryConsumed,
        ))
    }
}

struct Recv<'a, 'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> {
    call: Option<&'a mut Unary<'app, 'life, 'd, P, ID>>,
    slot: table::Registration<'life, 'd>,
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity> abi::Fiber<'d>
    for Recv<'_, 'app, 'life, 'd, P, ID>
{
    type Output = Result<handle::Delivery<'app, 'd, P, receive::UnaryResult<resident::Shared<'d>>>, error::Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, mut context) = call.into_parts();
        let this = this.get_mut();
        let Some(owner) = this.call.as_deref_mut() else { return task::Poll::Pending; };
        let wake = context.as_ref().completion();
        let mut driver = context.as_mut().driver();
        let result = owner.poll_with(driver.state_token(), &wake, &mut this.slot);
        if result.is_ready() {
            this.slot.clear();
            this.call = None;
        }
        result
    }
}
