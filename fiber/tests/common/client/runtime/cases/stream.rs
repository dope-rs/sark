use dope_fiber::session::Drive as _;
use std::{convert::Infallible, net::SocketAddr, num::NonZero, time::Duration};

use dope::core::driver::schedule::clock;
use dope::core::driver::schedule::clock::timer::delay;
use dope::{
    core::executor::{self, drive, session},
    manifold::client::attempt::queue::mailbox,
};
use dope_fiber::task::Fiber;
use dope_test::alloc::Tracker;
use sark_client::Client;
use sark_client::config::Config;
use sark_client::{Failure, protocol::response};
use sark_core::http::method::Method;

use crate::common::client::{
    Shutdown,
    runtime::{self, WaitError, cases::Flavor, diagnostic, origins, pools},
};

#[derive(Debug)]
pub enum Exchange<'d> {
    Response(Failure<Infallible, mailbox::Error<'d>>),
    Drive(drive::Error),
    Timer(delay::Error),
    Clock(clock::Range),
    Wait(WaitError),
    Head(Option<response::Event<'d>>),
    Allocation { allocs: usize, frees: usize },
}

impl From<Failure> for Exchange<'_> {
    fn from(error: Failure) -> Self {
        Self::Response(error.widen())
    }
}

impl<'d> From<Failure<Infallible, mailbox::Error<'d>>> for Exchange<'d> {
    fn from(error: Failure<Infallible, mailbox::Error<'d>>) -> Self {
        Self::Response(error)
    }
}

pub enum Scenario<'a> {
    Interleave {
        first: &'a str,
        second: &'a str,
        gap: Duration,
    },
    Cancel {
        first: &'a str,
        method: Method,
        second: &'a str,
        body: &'a [u8],
    },
}

impl Scenario<'_> {
    pub fn run(
        self,
        flavor: Flavor,
        addr: SocketAddr,
        config: Config,
        capacity: NonZero<usize>,
    ) -> Result<u16, String> {
        match flavor {
            Flavor::Fixed => pools::Plan::new(addr, config, capacity.get(), 2)
                .map_err(|error| diagnostic(runtime::Failure::Config(error)))?
                .enter(
                    (),
                    |mut app| {
                        app.wait()
                            .map_err(Exchange::Wait)
                            .and_then(|()| self.drive(app.app, &app.handle))
                            .map_err(diagnostic)
                    },
                    &mut Shutdown,
                )?,
            Flavor::OnDemand => origins::Plan::new(config, capacity.get(), 2, 1)
                .map_err(|error| diagnostic(runtime::Failure::DynamicPort(error)))?
                .enter(
                    (),
                    |app| self.drive(app.app, &app.handle).map_err(diagnostic),
                    &mut Shutdown,
                )?,
        }
    }

    fn drive<'app, 'd: 'app, C: Client<'app, 'd>>(
        self,
        runtime: &mut session::App<'_, '_, 'd, impl executor::raw::App<'d>, Shutdown>,
        client: &C,
    ) -> Result<u16, Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
        for<'event> &'event mut C::Stream:
            Fiber<'d, Output = Option<Result<response::Event<'d>, Failure>>>,
    {
        match self {
            Self::Interleave { first, second, gap } => {
                let mut first = runtime
                    .drive((), client.stream_get(first))
                    .map_err(Exchange::Drive)?
                    .map_err(Exchange::from)?;
                let event = runtime
                    .drive((), &mut first)
                    .map_err(Exchange::Drive)?
                    .ok_or(Exchange::Head(None))?
                    .map_err(|error| Exchange::Response(error.widen()))?;
                if !matches!(&event, response::Event::Head(_)) {
                    return Err(Exchange::Head(Some(event)));
                }
                if !gap.is_zero() {
                    let sleep = client.sleep(gap).map_err(Exchange::Timer)?;
                    runtime.drive((), sleep).map_err(Exchange::Drive)?;
                }
                let second = runtime
                    .drive((), client.send_with(Method::GET, second, &[], &[]))
                    .map_err(Exchange::Drive)?
                    .map_err(Exchange::from)?;
                while let Some(event) = runtime.drive((), &mut first).map_err(Exchange::Drive)? {
                    event.map_err(|error| Exchange::Response(error.widen()))?;
                }
                Ok(second.status().as_u16())
            }
            Self::Cancel {
                first,
                method,
                second,
                body,
            } => runtime
                .drive(
                    (),
                    dope_fiber::fiber!('_ => async move {
                        let first = client.stream_get(first).await.map_err(Exchange::from)?;
                        let ((), [allocs, frees]) = Tracker::counts(|| drop(first));
                        if (allocs, frees) != (0, 0) {
                            return Err(Exchange::Allocation { allocs, frees });
                        }
                        let second = client
                            .send_with(method, second, &[], body)
                            .await
                            .map_err(Exchange::from)?;
                        Ok(second.status().as_u16())
                    }),
                )
                .map_err(Exchange::Drive)?,
        }
    }
}
