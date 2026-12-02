use std::{convert::Infallible, net::SocketAddr};

use dope::core::executor::task::time::sleep;
use dope::{
    core::driver::schedule::clock, core::executor::drive, manifold::client::attempt::queue::mailbox,
};
use o3::alloc;
use sark_client::{self as client, config, dynamic::channel};
use sark_client::{Failure, reply::Scoped};
use sark_http::method::Method;

use crate::common::client::{
    Shutdown,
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

    pub fn try_run<R, C>(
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
                            .drive(client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?
                            .map_err(Failure::widen);
                        Ok::<R, Step>(check(outcome))
                    },
                    &mut Shutdown,
                    terminal,
                )
                .map_err(Error::Fixed)?
                .map_err(Error::Step),
            Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(Error::DynamicPlan)?
                .enter(
                    (),
                    move |app| -> Result<_, Step> {
                        let client = app.handle;
                        let outcome = app
                            .app
                            .drive(client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?;
                        Ok::<R, Step>(check(outcome))
                    },
                    &mut Shutdown,
                    terminal,
                )
                .map_err(Error::Dynamic)?
                .map_err(Error::Step),
        }
    }
}
