use dope::core::dope_sys::io::reactor::event::Report;
use std::{net::SocketAddr, num::NonZero, time::Duration};

use dope::core::{
    driver::schedule::clock,
    executor::{self, session},
};
use sark_client::{Ready, Request, config::Config};
use sark_http::method::Method;

use self::stream::Exchange;
use crate::common::client::{
    Shutdown,
    runtime::{origins, pools},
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

    fn fetch_pair<'app, 'd: 'app, D: executor::raw::App<'d>, C: Request<'app, 'd>>(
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

    pub fn gets(
        self,
        addr: SocketAddr,
        config: Config,
        capacity: NonZero<usize>,
        first: &[&str],
        after: Option<(Duration, &[&str])>,
    ) -> Vec<u16> {
        let count = first.len() + after.map_or(0, |(_, paths)| paths.len());
        match self {
            Self::Fixed => pools::Plan::new(addr, config, capacity.get(), 1)
                .expect("HTTP client plan")
                .enter(
                    (),
                    |mut app| {
                        app.wait().expect("fixed connector ready");
                        let mut codes = Vec::with_capacity(count);
                        Self::fetch(app.app, &app.handle, first, &mut codes)
                            .expect("batch response");
                        if let Some((gap, second)) = after {
                            let sleep = app.handle.sleep(gap).expect("inter-request timer");
                            app.app.drive(sleep).expect("inter-request delay");
                            Self::fetch(app.app, &app.handle, second, &mut codes)
                                .expect("batch response");
                        }
                        codes
                    },
                    &mut Shutdown,
                ),
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .expect("on-demand HTTP client plan")
                .enter(
                    (),
                    |app| {
                        let mut codes = Vec::with_capacity(count);
                        Self::fetch(app.app, &app.handle, first, &mut codes)
                            .expect("batch response");
                        if let Some((gap, second)) = after {
                            let sleep = app.handle.sleep(gap).expect("inter-request timer");
                            app.app.drive(sleep).expect("inter-request delay");
                            Self::fetch(app.app, &app.handle, second, &mut codes)
                                .expect("batch response");
                        }
                        codes
                    },
                    &mut Shutdown,
                ),
        }
    }

    pub fn pair(self, addr: SocketAddr, config: Config, gap: Duration) -> [u16; 2] {
        let offset = Duration::from_millis(1);
        match self {
            Self::Fixed => pools::Plan::new(addr, config, 1, 1)
                .expect("HTTP client plan")
                .enter_at(
                    offset,
                    |app| {
                        app.app
                            .drive_on(app.start, app.handle.wait_active())
                            .expect("fixed connector drive")
                            .expect("fixed connector ready");
                        Self::fetch_pair(app.app, &app.handle, app.start, gap)
                            .expect("batch response")
                    },
                    &mut Shutdown,
                ),
            Self::OnDemand => origins::Plan::new(config, 1, 1, 1)
                .expect("on-demand HTTP client plan")
                .enter_at(
                    offset,
                    |app| {
                        Self::fetch_pair(app.app, &app.handle, app.start, gap)
                            .expect("batch response")
                    },
                    &mut Shutdown,
                ),
        }
    }
}
