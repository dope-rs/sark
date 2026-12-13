use std::{assert_matches, convert::Infallible, fmt::Debug, task::Poll};

use dope::core::executor::drive;
use dope_fiber::{
    session::Drive,
    task::{Fiber, context::PollCall},
};
use sark_client::{Error, Failure, Request, Safety, exchange::capacity};
use sark_core::http::method::Method;

pub struct Pending;

impl Pending {
    pub fn staging<'app, 'd: 'app, M: Debug>(
        app: &mut impl Drive<'d>,
        client: impl Request<'app, 'd, Error = Failure<Infallible, M>>,
        checked: &mut bool,
    ) {
        let task = dope_fiber::fiber!('_ => async move {
            match client.send_with(Method::GET, "/", &[], &[]).await {
                Err(error) => {
                    assert_matches!(error.cause(), Error::Capacity(capacity::Error::ResponseStaging));
                    assert_eq!(error.safety(), Safety::PossiblyCommitted);
                }
                Ok(_) => unreachable!("response"),
            }
            *checked = true;
            Pending.await;
        });
        assert_matches!(app.drive((), task), Err(drive::Error::Shutdown));
    }
}

impl<'d> Fiber<'d> for Pending {
    type Output = ();

    fn poll(_: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        Poll::Pending
    }
}

pub mod head;

pub mod framing;
