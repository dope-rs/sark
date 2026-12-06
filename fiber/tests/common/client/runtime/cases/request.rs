use std::{convert::Infallible, net::SocketAddr};

use dope::{core::executor::drive, manifold::client::attempt::queue::mailbox};
use sark_client::config;
use sark_client::{Failure, reply::Scoped};
use sark_http::method::Method;

use crate::common::client::{
    Shutdown,
    runtime::{WaitError, cases::Flavor, origins, pools},
};

#[derive(Debug)]
pub enum Step {
    Wait(WaitError),
    Drive(drive::Error),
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

    pub fn run<R: std::fmt::Debug, C>(self, check: C) -> R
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
                .expect("HTTP client plan")
                .enter(
                    (),
                    move |mut app| -> Result<_, Step> {
                        let client = app.handle;
                        app.wait().map_err(Step::Wait)?;
                        let outcome = app
                            .app
                            .drive(sark_client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?
                            .map_err(Failure::widen);
                        Ok(check(outcome))
                    },
                    &mut Shutdown,
                ),
            Flavor::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .expect("on-demand HTTP client plan")
                .enter(
                    (),
                    move |app| -> Result<_, Step> {
                        let client = app.handle;
                        let outcome = app
                            .app
                            .drive(sark_client::Request::send_with(
                                &client, method, path, headers, body,
                            ))
                            .map_err(Step::Drive)?;
                        Ok(check(outcome))
                    },
                    &mut Shutdown,
                ),
        }
        .expect("HTTP request execution")
    }
}
