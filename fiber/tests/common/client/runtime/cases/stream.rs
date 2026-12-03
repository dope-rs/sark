use dope::core::dope_sys::io::reactor::event::Report;
use std::{convert::Infallible, net::SocketAddr, num::NonZero, time::Duration};

use dope::core::{driver::schedule::clock, executor::task::time::sleep};
use dope::{core::executor::drive, manifold::client::attempt::queue::mailbox};
use dope_test::alloc::Tracker;
use sark_client::config::Config;
use sark_client::{Failure, protocol::response};
use sark_http::method::Method;

use crate::common::client::runtime::{
    self, Error, WaitError,
    cases::{Flavor, request::Step},
    origins, pools,
};

#[derive(Debug)]
pub enum Exchange<'d> {
    Response(Failure<Infallible, mailbox::Error<'d>>),
    Drive(drive::Error),
    Timer(sleep::Error),
    Clock(clock::Range),
    Wait(WaitError),
    Head(Option<response::Event<'d>>),
    Allocation { allocs: usize, frees: usize },
}

impl<'d> From<Failure> for Exchange<'d> {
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

pub struct Stream<'a> {
    flavor: Flavor,
    addr: SocketAddr,
    config: Config,
    capacity: NonZero<usize>,
    scenario: Scenario<'a>,
}

impl<'a> Stream<'a> {
    pub fn new(
        flavor: Flavor,
        addr: SocketAddr,
        config: Config,
        capacity: NonZero<usize>,
        scenario: Scenario<'a>,
    ) -> Self {
        Self {
            flavor,
            addr,
            config,
            capacity,
            scenario,
        }
    }

    pub fn try_run<R, C>(
        self,
        check: C,
        report: &mut impl Report<Event = crate::common::Reported>,
    ) -> Result<R, Error<R, Step>>
    where
        C: for<'d> FnOnce(Result<u16, Exchange<'d>>) -> R,
    {
        let Self {
            flavor,
            addr,
            config,
            capacity,
            scenario,
        } = self;
        match flavor {
            Flavor::Fixed => pools::Plan::new(addr, config, capacity.get(), 2).map_err(|error| Error::build(runtime::Failure::Plan(error)))?
                .enter((), move |mut app| -> Result<_, Step> {
                    let client = app.handle;
                    app.wait().map_err(Step::Wait)?;
                    let outcome = (|| match scenario {
                        Scenario::Interleave { first, second, gap } => {
                            let mut first = app.app.drive(client.stream_get(first)).map_err(Exchange::Drive)?.map_err(|error| Exchange::Response(error.widen()))?;
                            let event = app.app.drive(&mut first).map_err(Exchange::Drive)?.ok_or(Exchange::Head(None))?.map_err(|error| Exchange::Response(error.widen()))?;
                            if !matches!(&event, response::Event::Head(_)) { return Err(Exchange::Head(Some(event))); }
                            if !gap.is_zero() {
                                let sleep = client.sleep(gap).map_err(Exchange::Timer)?;
                                app.app.drive(sleep).map_err(Exchange::Drive)?;
                            }
                            let second = app.app.drive(client.get(second)).map_err(Exchange::Drive)?.map_err(|error| Exchange::Response(error.widen()))?;
                            while let Some(event) = app.app.drive(&mut first).map_err(Exchange::Drive)? {
                                event.map_err(|error| Exchange::Response(error.widen()))?;
                            }
                            Ok(second.status().as_u16())
                        }
                        Scenario::Cancel { first, method, second, body } => {
                            app.app.drive(dope_fiber::fiber!('_ => async move {
                                let first = client.stream_get(first).await.map_err(|error| Exchange::Response(error.widen()))?;
                                let ((), [allocs, frees]) = Tracker::counts(|| drop(first));
                                if (allocs, frees) != (0, 0) {
                                    return Err(Exchange::Allocation { allocs, frees });
                                }
                                let second = client.send(method, second, body).await.map_err(|error| Exchange::Response(error.widen()))?;
                                Ok(second.status().as_u16())
                            })).map_err(Exchange::Drive)?
                        }
                    })();
                    Ok::<R, Step>(check(outcome))
                }, report,
                ),
            Flavor::OnDemand => origins::Plan::new(config, capacity.get(), 2, 1).map_err(|error| Error::build(runtime::Failure::DynamicPort(error)))?
                .enter((), move |app| -> Result<_, Step> {
                    let client = app.handle;
                    let outcome = (|| match scenario {
                        Scenario::Interleave { first, second, gap } => {
                            let mut first = app.app.drive(client.stream_get(first)).map_err(Exchange::Drive)?.map_err(Exchange::Response)?;
                            let event = app.app.drive(&mut first).map_err(Exchange::Drive)?.ok_or(Exchange::Head(None))?.map_err(|error| Exchange::Response(error.widen()))?;
                            if !matches!(&event, response::Event::Head(_)) { return Err(Exchange::Head(Some(event))); }
                            if !gap.is_zero() {
                                let sleep = client.sleep(gap).map_err(Exchange::Timer)?;
                                app.app.drive(sleep).map_err(Exchange::Drive)?;
                            }
                            let second = app.app.drive(client.get(second)).map_err(Exchange::Drive)?.map_err(Exchange::Response)?;
                            while let Some(event) = app.app.drive(&mut first).map_err(Exchange::Drive)? {
                                event.map_err(|error| Exchange::Response(error.widen()))?;
                            }
                            Ok(second.status().as_u16())
                        }
                        Scenario::Cancel { first, method, second, body } => {
                            app.app.drive(dope_fiber::fiber!('_ => async move {
                                let first = client.stream_get(first).await.map_err(Exchange::Response)?;
                                let ((), [allocs, frees]) = Tracker::counts(|| drop(first));
                                if (allocs, frees) != (0, 0) {
                                    return Err(Exchange::Allocation { allocs, frees });
                                }
                                let second = client.send(method, second, body).await.map_err(Exchange::Response)?;
                                Ok(second.status().as_u16())
                            })).map_err(Exchange::Drive)?
                        }
                    })();
                    Ok::<R, Step>(check(outcome))
                }, report,
                ),
        }
    }
}
