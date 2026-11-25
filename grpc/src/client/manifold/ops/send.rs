use std::task;

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready::wake::table;
use o3::base::cell::region;
use sark_h2::stream;

use crate::{
    Reason,
    client::manifold::{channel, error, handle, ops::cancels},
};

pub trait Upload<'d>: Sized {
    type Finished<'app, 'life, P: ?Sized + 'app, ID: Identity>
    where
        'd: 'app + 'life,
        ID: 'life;
    const CONSUMED: Reason;

    fn key(&self) -> stream::Key;

    fn into_finished<'app, 'life, P: ?Sized + 'app, ID: Identity>(
        stream: cancels::Registered<Self>,
        scope: handle::Scope<'app, 'life, 'd, P, ID>,
    ) -> Self::Finished<'app, 'life, P, ID>
    where
        'd: 'app;

    fn consumed() -> error::Error {
        error::Error::Protocol(crate::Status::new(crate::Code::Internal, Self::CONSUMED))
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    handle::Scope<'app, 'life, 'd, P, ID>
{
    pub(in crate::client::manifold) fn try_send<C: crate::Codec, U: Upload<'d>>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        stream: &mut cancels::Registered<U>,
        codec: &mut C,
        message: &C::Encode,
    ) -> task::Poll<Result<(), error::Error>> {
        let shared = &self.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |state, scope, sink| {
                let done = (scope, sink);
                shared.drain(state, &done);
                let active = state.active_mut(self.connection)?;
                let result = active.session.state.send(
                    stream.key(), codec, message, &done,
                );
                active.admit(shared, result)
            },
        )
    }
}
