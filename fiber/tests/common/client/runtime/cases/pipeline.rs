use std::{net::SocketAddr, time::Duration};

use dope::core::{driver::route::Identity, io::Report};
use sark_client::protocol::response::Event;
use sark_client::{Stream, config::report};
use sark_http::method::Method;

use crate::common::client::{
    config::Config as _,
    runtime::{
        cases::{
            Flavor,
            request::{Error, Step},
            stream::Exchange,
        },
        origins, pools,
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

pub fn try_run<R>(
    flavor: Flavor,
    addr: SocketAddr,
    check: impl for<'d> FnOnce(Result<(Capture, Capture), Exchange<'d>>) -> R,
    report: &mut impl Report,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> Result<R, Error> {
    let config = flavor
        .try_config(addr)
        .map_err(Error::Host)?
        .timeout(Duration::from_secs(2))
        .request_pool(2, 4096)
        .queue_bytes(4096)
        .inflight(2);
    match flavor {
        Flavor::Fixed => pools::Plan::new(addr, config, 1, 2)
            .map_err(Error::FixedPlan)?
            .enter(
                (),
                |mut app| {
                    let client = app.handle;
                    app.wait().map_err(Step::Wait)?;
                    let result = (|| {
                        let mut head = app
                            .app
                            .drive(client.stream_with(Method::HEAD, "/head", &[], &[]))
                            .map_err(Exchange::Drive)?
                            .map_err(|error| Exchange::Response(error.widen()))?;
                        let mut get = app
                            .app
                            .drive(client.stream_get("/get"))
                            .map_err(Exchange::Drive)?
                            .map_err(|error| Exchange::Response(error.widen()))?;
                        Ok((
                            try_capture(app.app, &mut head)?,
                            try_capture(app.app, &mut get)?,
                        ))
                    })();
                    Ok(check(result))
                },
                report,
                terminal,
            )
            .map_err(Error::Fixed)?
            .map_err(Error::Step),
        Flavor::OnDemand => origins::Plan::new(config, 1, 2, 1)
            .map_err(Error::DynamicPlan)?
            .enter(
                (),
                |app| {
                    let client = app.handle;
                    let result = (|| {
                        let mut head = app
                            .app
                            .drive(client.stream_with(Method::HEAD, "/head", &[], &[]))
                            .map_err(Exchange::Drive)?
                            .map_err(Exchange::Response)?;
                        let mut get = app
                            .app
                            .drive(client.stream_get("/get"))
                            .map_err(Exchange::Drive)?
                            .map_err(Exchange::Response)?;
                        Ok((
                            try_capture(app.app, &mut head)?,
                            try_capture(app.app, &mut get)?,
                        ))
                    })();
                    Ok(check(result))
                },
                report,
                terminal,
            )
            .map_err(Error::Dynamic)?
            .map_err(Error::Step),
    }
}

fn try_capture<'app, 'd: 'app, B: ?Sized, ID: Identity, E: 'app>(
    runtime: &mut dope::core::executor::session::App<
        '_,
        '_,
        'd,
        impl dope::core::executor::raw::App<'d>,
        impl dope::core::io::Report,
        impl dope::core::executor::Startup,
    >,
    stream: &mut Stream<'app, 'd, B, ID, E>,
) -> Result<Capture, Exchange<'d>>
where
    report::Never: report::Policy<E, Detail<'app> = std::convert::Infallible>,
{
    let mut capture = Capture::default();
    while let Some(event) = runtime.drive(&mut *stream).map_err(Exchange::Drive)? {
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
    Ok(capture)
}
