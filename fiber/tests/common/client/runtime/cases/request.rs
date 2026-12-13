use dope_fiber::session::Drive as _;
use std::{convert::Infallible, net::SocketAddr};

use dope::manifold::client::attempt::queue::mailbox;
use sark_client::{Failure, reply::Scoped};
use sark_client::{Request as _, config};
use sark_core::http::method::Method;

use crate::common::client::{
    Shutdown,
    runtime::{self, cases::Flavor, diagnostic, origins, pools},
};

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

    pub fn run(
        self,
        check: impl for<'scope, 'd> FnOnce(
            Result<Scoped<'scope, 'd>, Failure<Infallible, mailbox::Error<'d>>>,
        ),
    ) -> Result<(), String> {
        match self.flavor {
            Flavor::Fixed => pools::Plan::new(self.addr, self.config, 1, 1)
                .map_err(|error| diagnostic(runtime::Failure::Config(error)))?
                .enter(
                    (),
                    |mut app| {
                        app.wait().map_err(diagnostic)?;
                        let outcome = app
                            .app
                            .drive(
                                (),
                                app.handle.send_with(
                                    self.method,
                                    self.path,
                                    self.headers,
                                    self.body,
                                ),
                            )
                            .map_err(diagnostic)?
                            .map_err(Failure::widen);
                        check(outcome);
                        Ok(())
                    },
                    &mut Shutdown,
                ),
            Flavor::OnDemand => origins::Plan::new(self.config, 1, 1, 1)
                .map_err(|error| diagnostic(runtime::Failure::DynamicPort(error)))?
                .enter(
                    (),
                    |app| {
                        app.app
                            .drive(
                                (),
                                app.handle.send_with(
                                    self.method,
                                    self.path,
                                    self.headers,
                                    self.body,
                                ),
                            )
                            .map_err(diagnostic)
                            .map(check)
                    },
                    &mut Shutdown,
                ),
        }?
    }
}
