use dope_fiber::session::Drive as _;
use std::{iter, net::SocketAddr, num::NonZero, time::Duration};

use dope::core::{
    driver::schedule::clock,
    executor::{self, session},
};
use sark_client::Client;
use sark_client::{Ready, config::Config};
use sark_core::http::method::Method;

use self::stream::Exchange;
use crate::common::client::{
    Shutdown,
    runtime::{Failure, WaitError, diagnostic, origins, pools},
};

pub mod events;
pub mod pipeline;
mod request;
pub use request::Request;
pub mod stream;

#[derive(Clone, Copy)]
pub enum Flavor {
    Fixed,
    OnDemand,
}

impl Flavor {
    pub fn get(self, addr: SocketAddr, path: &str) -> Request<'_> {
        Request::get(self, addr, Config::new(addr.to_string()), path)
    }

    fn fetch<'app, 'd: 'app, C: Client<'app, 'd>>(
        app: &mut session::App<'_, '_, 'd, impl executor::raw::App<'d>, Shutdown>,
        client: &C,
        first: &[&str],
        after: Option<(Duration, &[&str])>,
    ) -> Result<Vec<u16>, Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
    {
        let mut codes = Vec::with_capacity(first.len() + after.map_or(0, |(_, paths)| paths.len()));
        for (gap, paths) in
            iter::once((None, first)).chain(after.map(|(gap, paths)| (Some(gap), paths)))
        {
            if let Some(gap) = gap {
                let sleep = client.sleep(gap).map_err(Exchange::Timer)?;
                app.drive((), sleep).map_err(Exchange::Drive)?;
            }
            for path in paths {
                let reply = app
                    .drive((), client.send_with(Method::GET, path, &[], &[]))
                    .map_err(Exchange::Drive)?
                    .map_err(Exchange::from)?;
                codes.push(reply.status().as_u16());
            }
        }
        Ok(codes)
    }

    fn fetch_reuse<'app, 'd: 'app, D: executor::raw::App<'d>, C: sark_client::Request<'app, 'd>>(
        app: &mut session::App<'_, '_, 'd, D, Shutdown>,
        client: &C,
        start: clock::Deadline<'d>,
        gap: Duration,
    ) -> Result<[u16; 3], Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
    {
        let next = start.try_add(gap).map_err(Exchange::Clock)?;
        let tick = next
            .try_add(Duration::from_nanos(1))
            .map_err(Exchange::Clock)?;
        let mut codes = [0; 3];
        let calls = [("/first", start), ("/second", next), ("/third", tick)];
        for (code, (path, now)) in codes.iter_mut().zip(calls) {
            let reply = app
                .drive(now, client.send_with(Method::GET, path, &[], &[]))
                .map_err(Exchange::Drive)?
                .map_err(Exchange::from)?;
            *code = reply.status().as_u16();
        }
        Ok(codes)
    }

    pub fn gets(
        self,
        addr: SocketAddr,
        config: Config,
        capacity: NonZero<usize>,
        first: &[&str],
        after: Option<(Duration, &[&str])>,
    ) -> Result<Vec<u16>, String> {
        match self {
            Self::Fixed => pools::Plan::new(addr, config, capacity.get(), 1)
                .map_err(|error| diagnostic(Failure::Config(error)))?
                .enter(
                    (),
                    |mut app| {
                        app.wait()
                            .map_err(Exchange::Wait)
                            .and_then(|()| Self::fetch(app.app, &app.handle, first, after))
                            .map_err(diagnostic)
                    },
                    &mut Shutdown,
                )?,
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(|error| diagnostic(Failure::DynamicPort(error)))?
                .enter(
                    (),
                    |app| Self::fetch(app.app, &app.handle, first, after).map_err(diagnostic),
                    &mut Shutdown,
                )?,
        }
    }

    pub fn reuse(
        self,
        addr: SocketAddr,
        config: Config,
        gap: Duration,
    ) -> Result<[u16; 3], String> {
        let offset = Duration::from_millis(1);
        match self {
            Self::Fixed => pools::Plan::new(addr, config, 1, 1)
                .map_err(|error| diagnostic(Failure::Config(error)))?
                .enter_at(
                    (),
                    offset,
                    |app, (start, _)| {
                        app.app
                            .drive(start, app.handle.wait_active())
                            .map_err(Exchange::Drive)
                            .and_then(|ready| {
                                ready.map_err(|error| Exchange::Wait(WaitError::Connector(error)))
                            })
                            .and_then(|()| Self::fetch_reuse(app.app, &app.handle, start, gap))
                            .map_err(diagnostic)
                    },
                    &mut Shutdown,
                )?,
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(|error| diagnostic(Failure::DynamicPort(error)))?
                .enter_at(
                    (),
                    offset,
                    |app, (start, _)| {
                        Self::fetch_reuse(app.app, &app.handle, start, gap).map_err(diagnostic)
                    },
                    &mut Shutdown,
                )?,
        }
    }
}
