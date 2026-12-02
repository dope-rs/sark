use o3::buffer::segments;
use sark_core::manifold::{Invoke, Route};
use sark_http::payload::response::dispatch;
use std::convert::Infallible;

use std::{cell::Cell, net::SocketAddr};

use dope::{
    core::{
        driver::{
            route::{KeyTag, table::conn},
            settings,
        },
        io::{socket, socket::option::Switch},
    },
    manifold::{app::env::quota, network::listener::config::Prepared},
    net::tcp,
};
use o3::buffer::resident::bound;
use sark_h2::server::{self, runtime::Plan, service::Request};
use sark_http::payload::{
    fixed,
    response::{Static, headers::Entry, status::Code},
};

use crate::common::headers::TEXT;

pub const ROUTE: u8 = 7;

pub fn listener() -> Prepared<tcp::Tcp> {
    Prepared {
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        connections: conn::Capacity::fixed::<1>(),
        per_ip: Some(quota::PerIp::fixed::<1>()),
        direct_flights: Default::default(),
        backlog: socket::Backlog::fixed::<1>(),
        stream: tcp::StreamConfig {
            no_delay: Some(Switch::On),
            ..Default::default()
        },
        transport: tcp::Config::for_tcp(Some(socket::Reuse::Port), None),
        egress: Default::default(),
    }
}

pub const fn config() -> server::Config {
    server::Config {
        max_request_body_bytes: 0,
        max_request_body_chunks: 0,
        max_connection_body_bytes: 0,
        max_connection_body_chunks: 0,
        max_outbound_bytes: 1,
    }
}

pub struct Lexical<'a>(pub &'a Cell<usize>);

impl Lexical<'_> {
    pub fn try_plan() -> Result<Plan<KeyTag<ROUTE>>, server::ConfigError> {
        Plan::new(
            listener(),
            settings::Receive::fixed::<2, 4096>(),
            server::Config {
                max_request_body_bytes: 1024,
                max_request_body_chunks: 8,
                max_connection_body_bytes: 1024,
                max_connection_body_chunks: 8,
                max_outbound_bytes: 4096,
            },
        )
    }
}

impl Route<Self> for Lexical<'_> {
    type Request = Request<'static>;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::AtMost<0>;
}

impl<'d, 'value> Invoke<'d, Self, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>, Infallible>
    for Lexical<'_>
{
    type Response<'req>
        = Static<'d, [Entry<'req>; 1]>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: sark_http::request::Source + 'req>(
        _: Request<'req, O, &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>>,
        state: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        state.0.set(state.0.get() + 1);
        Static::new(Code::OK, [TEXT], fixed::Body::new(b""))
    }
}

pub struct Construction<'a>(pub &'a Cell<bool>);

impl<O> server::app::Response<O> for Construction<'_> {}
impl<E, O> server::app::Diagnostic<E, O> for Construction<'_> {}

impl<'d>
    server::runtime::app::Fault<
        'd,
        dope::manifold::network::wire::Identity,
        std::convert::Infallible,
        KeyTag<0>,
        server::runtime::Build<o3::alloc::Error>,
    > for Construction<'_>
{
    fn construction(&mut self, cause: server::runtime::Build<o3::alloc::Error>) {
        assert_eq!(
            cause,
            server::runtime::Build::App(o3::alloc::Error::Overflow)
        );
        self.0.set(true);
    }
}
