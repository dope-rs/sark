use std::convert::Infallible;

use dope::manifold::client::attempt;
use dope::manifold::client::conn::open;
use dope::manifold::client::port::error::Open;
use dope::manifold::network::conn::event;
use dope_fiber::reply;
use sark_http::uri;

#[derive(Debug)]
pub enum Error<M = Infallible> {
    Resolve(uri::Host),
    IdentityExhausted,
    Activation(Open),
    Reply(reply::raw::Error),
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

const _: () = assert!(size_of::<Error>() <= 5 * size_of::<u32>());
