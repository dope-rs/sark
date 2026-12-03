use dope::core::dope_sys::io::reactor::event::Report;
use std::{convert::Infallible, net::SocketAddr, num::NonZero, time::Duration};

use dope::core::{
    driver::schedule::clock,
    executor::{self, session},
};
use sark_client::{Ready, Request, config::Config};
use sark_http::method::Method;

use self::stream::Exchange;
use crate::common::client::{
    Shutdown,
    runtime::{Error, Failure, WaitError, origins, pools},
};

pub mod events;
pub mod pipeline;
pub mod request;
pub mod stream;

#[derive(Clone, Copy)]
pub enum Flavor {
    Fixed,
    OnDemand,
}

impl Flavor {
    pub fn get(self, addr: SocketAddr, path: &str) -> request::Request<'_> {
        request::Request::get(self, addr, Config::new(addr.to_string()), path)
    }

    fn fetch<'app, 'd: 'app, C: Request<'app, 'd>>(
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::common::Reported>,
            impl executor::Startup,
        >,
        client: &C,
        paths: &[&str],
        codes: &mut Vec<u16>,
    ) -> Result<(), Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
    {
        for path in paths {
            let reply = app
                .drive(client.send_with(Method::GET, path, &[], &[]))
                .map_err(Exchange::Drive)?
                .map_err(Exchange::from)?;
            codes.push(reply.status().as_u16());
        }
        Ok(())
    }

    fn pair<'app, 'd: 'app, D: executor::raw::App<'d>, C: Request<'app, 'd>>(
        app: &mut session::App<'_, '_, 'd, D, Shutdown>,
        client: &C,
        start: clock::Deadline<'d>,
        gap: Duration,
    ) -> Result<[u16; 2], Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
    {
        let next = start.try_add(gap).map_err(Exchange::Clock)?;
        let mut codes = [0; 2];
        for (code, (path, now)) in codes.iter_mut().zip([("/first", start), ("/second", next)]) {
            let reply = app
                .drive_on(now, client.send_with(Method::GET, path, &[], &[]))
                .map_err(Exchange::Drive)?
                .map_err(Exchange::from)?;
            *code = reply.status().as_u16();
        }
        Ok(codes)
    }

    pub fn try_gets<R>(
        self,
        addr: SocketAddr,
        config: Config,
        capacity: NonZero<usize>,
        first: &[&str],
        second: &[&str],
        gap: Option<Duration>,
        check: impl for<'d> FnOnce(Result<Vec<u16>, Exchange<'d>>) -> R,
    ) -> Result<R, Error<R>> {
        match self {
            Self::Fixed => pools::Plan::new(addr, config, capacity.get(), 1)
                .map_err(|error| Error::build(Failure::Plan(error)))?
                .enter(
                    (),
                    |mut app| {
                        let result = (|| {
                            app.wait().map_err(Exchange::Wait)?;
                            let mut codes = Vec::with_capacity(first.len() + second.len());
                            Self::fetch(app.app, &app.handle, first, &mut codes)?;
                            if let Some(gap) = gap {
                                let sleep = app.handle.sleep(gap).map_err(Exchange::Timer)?;
                                app.app.drive(sleep).map_err(Exchange::Drive)?;
                            }
                            Self::fetch(app.app, &app.handle, second, &mut codes)?;
                            Ok(codes)
                        })();
                        Ok::<R, Infallible>(check(result))
                    },
                    &mut Shutdown,
                ),
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(|error| Error::build(Failure::DynamicPort(error)))?
                .enter(
                    (),
                    |app| {
                        let result = (|| {
                            let mut codes = Vec::with_capacity(first.len() + second.len());
                            Self::fetch(app.app, &app.handle, first, &mut codes)?;
                            if let Some(gap) = gap {
                                let sleep = app.handle.sleep(gap).map_err(Exchange::Timer)?;
                                app.app.drive(sleep).map_err(Exchange::Drive)?;
                            }
                            Self::fetch(app.app, &app.handle, second, &mut codes)?;
                            Ok(codes)
                        })();
                        Ok::<R, Infallible>(check(result))
                    },
                    &mut Shutdown,
                ),
        }
    }

    pub fn try_pair<R>(
        self,
        addr: SocketAddr,
        config: Config,
        gap: Duration,
        check: impl for<'d> FnOnce(Result<[u16; 2], Exchange<'d>>) -> R,
    ) -> Result<R, Error<R>> {
        let offset = Duration::from_millis(1);
        match self {
            Self::Fixed => pools::Plan::new(addr, config, 1, 1)
                .map_err(|error| Error::build(Failure::Plan(error)))?
                .enter_at(
                    offset,
                    |app| {
                        let result = (|| {
                            app.app
                                .drive_on(app.start, app.handle.wait_active())
                                .map_err(Exchange::Drive)?
                                .map_err(|error| Exchange::Wait(WaitError::Connector(error)))?;
                            Self::pair(app.app, &app.handle, app.start, gap)
                        })();
                        Ok::<R, Infallible>(check(result))
                    },
                    &mut Shutdown,
                ),
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .map_err(|error| Error::build(Failure::DynamicPort(error)))?
                .enter_at(
                    offset,
                    |app| {
                        Ok::<R, Infallible>(check(Self::pair(app.app, &app.handle, app.start, gap)))
                    },
                    &mut Shutdown,
                ),
        }
    }
}
