use std::{convert::Infallible, net::SocketAddr};

use dope::{
    core::driver::schedule::clock, manifold::client::attempt::queue::mailbox,
    runtime::executor::drive,
};
use dope_fiber::{BlockOn as _, task::time::sleep};
use o3::alloc;
use sark_client::{
    Failure,
    reply::{Contiguous, Scoped},
};
use sark_client::{self as client, config, dynamic::channel};
use sark_http::method::Method;

use crate::common::client::{
    assert_shutdown,
    runtime::{self, WaitError, cases::Flavor, origins, pools},
};

#[derive(Debug)]
pub enum Error<F = runtime::Failure, D = runtime::Failure> {
    Host(alloc::Exhausted),
    FixedPlan(config::Error),
    DynamicPlan(channel::CreateError),
    Fixed(F),
    Dynamic(D),
    Step(Step),
}

#[derive(Debug)]
pub enum Step {
    Wait(WaitError),
    Drive(drive::Error),
    Clock(clock::Range),
    Timer(sleep::Error),
}

pub struct Request<'a> {
    flavor: Flavor,
    addr: SocketAddr,
    config: config::Config,
    method: Method,
    path: &'a str,
    headers: &'a [(&'a str, &'a str)],
    body: &'a [u8],
}

impl<'a> Request<'a> {
    pub fn new(
        flavor: Flavor,
        addr: SocketAddr,
        config: config::Config,
        method: Method,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: &'a [u8],
    ) -> Self {
        Self {
            flavor,
            addr,
            config,
            method,
            path,
            headers,
            body,
        }
    }

    pub fn get(flavor: Flavor, addr: SocketAddr, config: config::Config, path: &'a str) -> Self {
        Self::new(flavor, addr, config, Method::GET, path, &[], &[])
    }

    pub fn collect(self, terminal: fn(&dyn std::fmt::Debug) -> !) -> Contiguous {
        self.try_run(|result| result.expect("HTTP response"), terminal)
            .expect("HTTP request execution")
    }

    pub fn try_run<R, C>(
        self,
        check: C,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Error>
    where
        C: for<'d> FnOnce(Result<Contiguous, Failure<Infallible, mailbox::Error<'d>>>) -> R,
    {
        let Self {
            flavor,
            addr,
            config,
            method,
            path,
            headers,
            body,
        } = self;
        match flavor {
            Flavor::Fixed => pools::Plan::new(addr, config, 1, 1)
                .map_err(Error::FixedPlan)?
                .enter(
                    (),
                    move |mut app| -> Result<_, Step> {
                        let client = app.handle;
                        app.wait().map_err(Step::Wait)?;
                        let outcome = app
                            .app
                            .block_on(client.collect_with(method, path, headers, body))
                            .map_err(Step::Drive)?
                            .map_err(Failure::widen);
                        Ok::<R, Step>(check(outcome))
                    },
                    assert_shutdown,
                    terminal,
                )
                .map_err(Error::Fixed)?
                .map_err(Error::Step),
            Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(Error::DynamicPlan)?
                .enter(
                    (),
                    move |mut app| -> Result<_, Step> {
                        let client = app.handle;
                        let outcome = app
                            .app
                            .block_on(client.collect_with(method, path, headers, body))
                            .map_err(Step::Drive)?;
                        Ok::<R, Step>(check(outcome))
                    },
                    assert_shutdown,
                    terminal,
                )
                .map_err(Error::Dynamic)?
                .map_err(Error::Step),
        }
    }
    pub fn try_scoped<R, C>(
        self,
        check: C,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Error>
    where
        C: for<'scope, 'd> FnOnce(
            Result<Scoped<'scope, 'd>, Failure<Infallible, mailbox::Error<'d>>>,
        ) -> R,
    {
        let Self {
            flavor,
            addr,
            config,
            method,
            path,
            headers,
            body,
        } = self;
        match flavor {
            Flavor::Fixed => pools::Plan::new(addr, config, 1, 1)
                .map_err(Error::FixedPlan)?
                .enter(
                    (),
                    move |mut app| -> Result<_, Step> {
                        let client = app.handle;
                        app.wait().map_err(Step::Wait)?;
                        let outcome = app
                            .app
                            .block_on(client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?
                            .map_err(Failure::widen);
                        Ok::<R, Step>(check(outcome))
                    },
                    assert_shutdown,
                    terminal,
                )
                .map_err(Error::Fixed)?
                .map_err(Error::Step),
            Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(Error::DynamicPlan)?
                .enter(
                    (),
                    move |mut app| -> Result<_, Step> {
                        let client = app.handle;
                        let outcome = app
                            .app
                            .block_on(client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?;
                        Ok::<R, Step>(check(outcome))
                    },
                    assert_shutdown,
                    terminal,
                )
                .map_err(Error::Dynamic)?
                .map_err(Error::Step),
        }
    }
}
