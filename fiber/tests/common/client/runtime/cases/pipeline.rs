use dope::core::dope_sys::io::reactor::event::Report;
use dope_fiber::session::Drive as _;
use std::{net::SocketAddr, time::Duration};

use dope::core::executor::{self, session};
use dope_fiber::task::Fiber;
use sark_client::Client;
use sark_client::protocol::response::Event;
use sark_core::http::method::Method;

use crate::common::client::{
    config::Config as _,
    runtime::{
        Failure,
        cases::{Flavor, stream::Exchange},
        diagnostic, origins, pools,
    },
};

#[derive(Debug, Default)]
pub struct Capture {
    pub status: Option<u16>,
    pub body: Vec<u8>,
    pub data: usize,
    pub trailers: usize,
    pub informational: usize,
    pub early_hints: usize,
}

impl Capture {
    pub fn run(
        flavor: Flavor,
        addr: SocketAddr,
        report: &mut impl Report<Event = crate::common::Reported>,
    ) -> Result<(Self, Self), String> {
        let config = flavor
            .try_config(addr)
            .map_err(|error| diagnostic(Failure::Host(error)))?
            .timeout(Duration::from_secs(2))
            .request_pool(2, 4096)
            .queue_bytes(4096)
            .inflight(2);
        match flavor {
            Flavor::Fixed => pools::Plan::new(addr, config, 1, 2)
                .map_err(|error| diagnostic(Failure::Config(error)))?
                .enter(
                    (),
                    |mut app| {
                        app.wait()
                            .map_err(Exchange::Wait)
                            .and_then(|()| Self::pair(app.app, &app.handle))
                            .map_err(diagnostic)
                    },
                    report,
                )?,
            Flavor::OnDemand => origins::Plan::new(config, 1, 2, 1)
                .map_err(|error| diagnostic(Failure::DynamicPort(error)))?
                .enter(
                    (),
                    |app| Self::pair(app.app, &app.handle).map_err(diagnostic),
                    report,
                )?,
        }
    }

    fn pair<'app, 'd: 'app, C: Client<'app, 'd>>(
        runtime: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::common::Reported>,
            impl executor::Startup,
        >,
        client: &C,
    ) -> Result<(Self, Self), Exchange<'d>>
    where
        Exchange<'d>: From<C::Error>,
        for<'event> &'event mut C::Stream:
            Fiber<'d, Output = Option<Result<Event<'d>, sark_client::Failure>>>,
    {
        let mut head = runtime
            .drive((), client.stream_with(Method::HEAD, "/head", &[], &[]))
            .map_err(Exchange::Drive)?
            .map_err(Exchange::from)?;
        let mut get = runtime
            .drive((), client.stream_get("/get"))
            .map_err(Exchange::Drive)?
            .map_err(Exchange::from)?;
        let (mut first, mut second) = (Self::default(), Self::default());
        for (stream, capture) in [(&mut head, &mut first), (&mut get, &mut second)] {
            while let Some(event) = runtime.drive((), &mut *stream).map_err(Exchange::Drive)? {
                match event.map_err(|error| Exchange::Response(error.widen()))? {
                    Event::Informational(head) => {
                        capture.informational += 1;
                        capture.early_hints += usize::from(head.status().as_u16() == 103);
                    }
                    Event::Head(head) => capture.status = Some(head.status().as_u16()),
                    Event::Data(data) => {
                        capture.data += 1;
                        capture.body.extend_from_slice(data.as_slice());
                    }
                    Event::Trailers(_) => capture.trailers += 1,
                }
            }
        }
        Ok((first, second))
    }
}
