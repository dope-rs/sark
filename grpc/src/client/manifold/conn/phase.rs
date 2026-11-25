use std::{mem, task};

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::{ready, ready::wake::table};
use dope::core::random;
use dope::manifold::client::{close, conn};
use dope::manifold::client::open;
use o3::base::cell::region;

use crate::{
    client::{
        manifold::{
            channel, conn::active::Active, error, handle,
            ops::{cancels, send::Upload},
        },
        state::plan,
    },
};

pub(in crate::client::manifold) enum Phase<'d, ID: Identity> {
    Vacant(Option<error::Error>),
    Active {
        active: Active<'d, ID>,
        terminal: Option<error::Error>,
    },
    Retired {
        active: Active<'d, ID>,
        terminal: Option<error::Error>,
    },
}

const _: () = {
    assert!(
        mem::size_of::<Phase<'static, KeyTag<0>>>()
            == mem::size_of::<(
                Active<'static, KeyTag<0>>,
                Option<error::Error>,
                mem::Discriminant<Phase<'static, KeyTag<0>>>,
            )>()
    );
    assert!(
        mem::size_of::<Option<Phase<'static, KeyTag<0>>>>()
            == mem::size_of::<Phase<'static, KeyTag<0>>>()
    );
};

impl<'d, ID: Identity> Phase<'d, ID> {
    pub(super) const fn new() -> Self {
        Self::Vacant(None)
    }

    pub(super) fn connect(
        &mut self,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
        protocol: plan::Plan,
        seed: &random::Seed,
    ) -> Result<(), close::Reason> {
        if matches!(self, Self::Active { .. } | Self::Retired { .. }) {
            return Err(close::Reason::Local(close::LocalOrigin::Superseded));
        }
        match Active::new(lifetime, ready, protocol, seed) {
            Ok(active) => {
                *self = Self::Active {
                    active,
                    terminal: None,
                };
                Ok(())
            }
            Err(error) => {
                let reason = close::Reason::Capacity(close::Capacity::Transport);
                *self = Self::Vacant(Some(error::Error::Create(error)));
                Err(reason)
            }
        }
    }

    pub(in crate::client::manifold) fn open(&mut self) -> Option<&mut Active<'d, ID>> {
        match self {
            Self::Active { active, .. } => Some(active),
            Self::Vacant(_) | Self::Retired { .. } => None,
        }
    }

    pub(in crate::client::manifold) fn has_output(&self, conn: conn::Id<'d, ID>) -> bool {
        if let Self::Active { active, .. } | Self::Retired { active, .. } = self
            && active.connection() == conn
        {
            return active.has_output();
        }
        false
    }

    pub(in crate::client::manifold) fn owner_cap(&self) -> usize {
        if let Self::Active { active, .. } = self {
            return active.owner_cap();
        }
        0
    }

    pub(in crate::client::manifold) fn unavailable(&mut self) -> error::Error {
        match self.terminal() {
            Some(error) => error,
            None => error::Error::NotConnected,
        }
    }

    pub(in crate::client::manifold) fn terminal(&mut self) -> Option<error::Error> {
        let cause = match self {
            Self::Vacant(cause)
            | Self::Active {
                terminal: cause, ..
            }
            | Self::Retired {
                terminal: cause, ..
            } => cause,
        };
        Self::take(cause)
    }

    fn take(cause: &mut Option<error::Error>) -> Option<error::Error> {
        match cause {
            Some(error::Error::Exhausted(cause)) => Some(error::Error::Exhausted(*cause)),
            _ => cause.take(),
        }
    }

    pub(in crate::client::manifold) fn exhaust(&mut self, cause: open::Exhaustion) {
        if let Self::Vacant(terminal) = self {
            *terminal = Some(error::Error::Exhausted(cause));
        }
    }

    pub(in crate::client::manifold) fn disconnect(
        &mut self,
        conn: conn::Id<'d, ID>,
        reason: close::Reason,
    ) {
        let terminal = match self {
            Self::Active { active, terminal } if active.connection() == conn => {
                terminal.take().or(Some(error::Error::Disconnected(reason)))
            }
            Self::Retired { active, terminal } if active.connection() == conn => terminal.take(),
            Self::Vacant(_) | Self::Active { .. } | Self::Retired { .. } => return,
        };
        *self = Self::Vacant(terminal);
    }

    pub(in crate::client::manifold) fn fail(
        &mut self,
        conn: conn::Id<'d, ID>,
        failure: error::Error,
    ) {
        if let Self::Active { active, terminal } = self
            && active.connection() == conn
            && terminal.is_none()
        {
            match failure {
                error::Error::Prepare(_) | error::Error::Payload(_) | error::Error::Reserve(_) => {
                    *self = Self::Vacant(Some(failure));
                }
                failure => *terminal = Some(failure),
            }
        } else if let Self::Retired { active, terminal } = self
            && active.connection() == conn
            && terminal.is_none()
        {
            *terminal = Some(failure);
        }
    }

    pub(in crate::client::manifold) fn signal(&self, conn: conn::Id<'d, ID>) {
        if let Self::Active { active, .. } | Self::Retired { active, .. } = self
            && active.connection() == conn
        {
            active.wake();
        }
    }

    pub(super) fn get_mut(&mut self, conn: conn::Id<'d, ID>) -> Option<&mut Active<'d, ID>> {
        match self {
            Self::Active { active, .. } | Self::Retired { active, .. }
                if active.connection() == conn =>
            {
                Some(active)
            }
            Self::Vacant(_) | Self::Active { .. } | Self::Retired { .. } => None,
        }
    }

    pub(in crate::client::manifold) fn active_mut(
        &mut self,
        conn: conn::Id<'d, ID>,
    ) -> Result<&mut Active<'d, ID>, error::Error> {
        match self {
            Self::Active { active, .. } if active.connection() == conn => Ok(active),
            Self::Active { .. } => Err(error::Error::StaleCapability),
            Self::Retired { terminal, .. } | Self::Vacant(terminal) => {
                Err(Self::take(terminal).unwrap_or(error::Error::NotConnected))
            }
        }
    }
}

impl<'app, 'life, 'd: 'app, P: ?Sized + 'app, T, ID: Identity>
    handle::Call<'app, 'life, 'd, P, T, ID>
where
    T: Into<cancels::Call<'d>>,
{
    pub(in crate::client::manifold) fn new(
        scope: handle::Scope<'app, 'life, 'd, P, ID>,
        call: cancels::Registered<T>,
    ) -> Self {
        Self {
            scope,
            call: Some(call),
        }
    }

    pub(in crate::client::manifold) fn poll_finish(
        &mut self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> task::Poll<Result<T::Finished<'app, 'life, P, ID>, error::Error>>
    where
        T: Upload<'d>,
    {
        let Some(stream) = self.call.take() else {
            return task::Poll::Pending;
        };
        let shared = &self.scope.port.shared;
        table::Table::with_source(
            channel::raw::Source { shared, token },
            |state, scope, sink| {
                let done = (scope, sink);
                shared.drain(state, &done);
                {
                    match &mut state.phase {
                        Phase::Active { active, .. } => {
                            if active.connection() != self.scope.connection {
                                if shared.sender_waiters.has_waiters() {
                                    shared.publish_capacity(active.owner_cap());
                                }
                                return task::Poll::Ready(Err(error::Error::StaleCapability));
                            }
                            let result = active.session.state.finish(stream.key(), &done);
                            active.wake();
                            if shared.sender_waiters.has_waiters() {
                                shared.publish_capacity(active.owner_cap());
                            }
                            result?;
                            task::Poll::Ready(Ok(T::into_finished(stream, self.scope)))
                        }
                        Phase::Retired { active, terminal } => {
                            let error =
                                Phase::<ID>::take(terminal).unwrap_or(error::Error::NotConnected);
                            if active.connection() == self.scope.connection {
                                active.wake();
                            }
                            task::Poll::Ready(Err(error))
                        }
                        Phase::Vacant(terminal) => task::Poll::Ready(Err(
                            Phase::<ID>::take(terminal).unwrap_or(error::Error::NotConnected),
                        )),
                    }
                }
            },
        )
    }
}

mod raw {
    use super::{Phase, close, conn, error};
    use dope::core::driver::route::Identity;
    use std::ptr;

    impl<'d, ID: Identity> Phase<'d, ID> {
        pub(in crate::client::manifold) fn retire(&mut self, conn: conn::Id<'d, ID>, reason: close::Reason) {
            let parent = ptr::from_mut(self);
            if let Self::Active { active, terminal } = self
                && active.connection() == conn
            {
                let terminal = terminal.take().or(Some(error::Error::Disconnected(reason)));
                // The same exclusive, movable Active field is transferred without
                // a callback or fallible operation before its parent is restored.
                let active = unsafe { ptr::read(active) };
                unsafe { ptr::write(parent, Self::Retired { active, terminal }) };
            }
        }
    }
}
