use std::convert::Infallible;

use dope::core::driver::result::SubmitError;
use dope::manifold::client::{attempt, close, conn::open, port::error};
use dope::manifold::network::conn::event;
use dope_fiber::reply::store;
use sark_core::http::uri;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Open {
    Transport(error::Open),
    Reply(store::Error),
}

impl Open {
    pub(crate) fn close(self) -> close::Directive {
        let reason = match self {
            Self::Transport(error::Open::Unknown | error::Open::Exhausted) => {
                close::Reason::Capacity(close::Capacity::Transport)
            }
            Self::Transport(error::Open::Occupied) => {
                close::Reason::Local(close::LocalOrigin::ResourceFailure)
            }
            Self::Reply(_) => close::Reason::Capacity(close::Capacity::IngressRetention),
        };
        close::Directive::cut_final(reason)
    }
}

#[derive(Debug)]
pub enum Error<M = Infallible> {
    Resolve(uri::Host),
    IdentityExhausted,
    Activation(error::Open),
    Reply(store::Error),
    Mailbox(M),
    Attempt(attempt::ConnectFault),
}

impl<M> From<open::Exhaustion> for Error<M> {
    fn from(cause: open::Exhaustion) -> Self {
        match cause {
            open::Exhaustion::Identity => Self::IdentityExhausted,
            open::Exhaustion::Submission(error) => Self::Attempt(attempt::ConnectFault::Transport(
                event::ConnectError::Admission(error),
            )),
        }
    }
}

impl Error<Infallible> {
    pub fn generalize<M>(self) -> Error<M> {
        match self {
            Self::Resolve(error) => Error::Resolve(error),
            Self::IdentityExhausted => Error::IdentityExhausted,
            Self::Activation(error) => Error::Activation(error),
            Self::Reply(error) => Error::Reply(error),
            Self::Mailbox(error) => match error {},
            Self::Attempt(error) => Error::Attempt(error),
        }
    }
}

const _: () = {
    if size_of::<SubmitError>() == 1 {
        assert!(size_of::<Error>() <= 5 * size_of::<u32>());
    } else {
        assert!(size_of::<SubmitError>() == 3 * size_of::<usize>());
        assert!(size_of::<attempt::ConnectFault>() == 4 * size_of::<usize>());
        assert!(size_of::<Error>() == size_of::<attempt::ConnectFault>());
    }
};
