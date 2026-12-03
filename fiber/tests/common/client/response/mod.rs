use std::{convert::Infallible, task::Poll};

use dope::core::executor::task::{Fiber, context::PollCall};
use dope::manifold::client::attempt::queue::mailbox;
use sark_client::{Error, Failure, Safety, capacity, reply};

pub struct Pending;

impl Pending {
    pub fn staging(
        outcome: Result<reply::Scoped<'_, '_>, Failure<Infallible, mailbox::Error<'_>>>,
        checked: &mut bool,
    ) -> Self {
        assert!(
            matches!(&outcome, Err(error)
                if matches!(error.cause(), Error::Capacity(capacity::Error::ResponseStaging))
                    && error.safety() == Safety::PossiblyCommitted),
            "{:?}",
            outcome.as_ref().err(),
        );
        *checked = true;
        Self
    }
}

impl<'d> Fiber<'d> for Pending {
    type Output = ();

    fn poll(_: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        Poll::Pending
    }
}

pub mod head;
pub mod owners;

pub mod framing;
