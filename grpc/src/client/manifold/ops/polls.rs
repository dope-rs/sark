use dope::core::driver::{
    route::Identity,
    schedule::ready::{
        self,
        wake::{self, table},
    },
};
use o3::{base::cell::region, buffer::resident};
use table::raw::Index as _;

use crate::client::{
    call::{response, unary},
    manifold::{
        channel, conn::State,
        error,
        handle::{self, Delivery},
    },
    receive,
};

type Wait<'a, 'target, 'd> = Option<(
    &'a mut table::Registration<'target, 'd>,
    &'a wake::Waker<'d>,
)>;

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, ID: Identity>
    handle::Scope<'app, 'life, 'd, P, ID>
{
    fn finish<'target, 'scope, T>(
        self,
        state: &mut State<'d, ID>,
        ready: ready::Target<'d>,
        result: Result<receive::Progress<T>, crate::Status>,
        done: &(table::Scope<'scope>, table::Sink<'scope, 'life, 'd>),
        wait: Wait<'_, 'target, 'd>,
    ) -> Result<Option<Delivery<'app, 'd, P, T>>, error::Error>
    where
        'life: 'target,
    {
        ready.wake();
        match result? {
            receive::Progress::Ready(value) => Ok(Some(Delivery::new(value, ready, self.bound))),
            receive::Progress::Pending(index) => {
                if let Some(error) = state.terminal() {
                    return Err(error);
                }
                if let Some((lease, wake)) = wait {
                    channel::raw::Index(index, done.0)
                        .try_register(&done.1, lease, wake)
                        .map_err(error::Error::Completion)?;
                }
                Ok(None)
            }
        }
    }

    pub(in crate::client::manifold) fn poll_unary<'target>(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        call: &unary::Handle<'d>,
        wait: Wait<'_, 'target, 'd>,
    ) -> Result<
        Option<Delivery<'app, 'd, P, receive::UnaryResult<resident::Shared<'d>>>>,
        error::Error,
    >
    where
        'life: 'target,
    {
        let shared = &self.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |state, scope, sink| {
                let done = (scope, sink);
                shared.drain(state, &done);
                let active = state.active_mut(self.connection)?;
                let ready = active.ready;
                let session = &mut active.session.state;
                let result = match session.poll_unary(call.completion, &done) {
                    Ok(pending @ receive::Progress::Pending(_)) => {
                        match session.ingress.take_error() {
                            Ok(()) => Ok(pending),
                            Err(error) => Err(error),
                        }
                    }
                    result => result,
                };
                self.finish(state, ready, result, &done, wait)
            },
        )
    }

    pub(in crate::client::manifold) fn poll_response<'target>(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        call: &response::Stream<'d>,
        wait: Wait<'_, 'target, 'd>,
    ) -> Result<Option<Delivery<'app, 'd, P, receive::Response<resident::Shared<'d>>>>, error::Error>
    where
        'life: 'target,
    {
        let shared = &self.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |state, scope, sink| {
                let done = (scope, sink);
                shared.drain(state, &done);
                let active = state.active_mut(self.connection)?;
                let ready = active.ready;
                let result = active.session.state.poll_stream(call.completion, &done);
                self.finish(state, ready, result, &done, wait)
            },
        )
    }
}
