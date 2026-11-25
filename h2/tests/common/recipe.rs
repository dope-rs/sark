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
use sark_h2::server::{
    self,
    runtime::Plan,
    service::{Handler, Request},
};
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

pub struct Named;

impl Handler for Named {
    type Egress<'d> = bound::AtMost<4096>;
    type Output<'req, 'd> = Static<'d, [Entry<'req>; 0]>
    where
        Self: 'req,
        'd: 'req;

    fn handle<'req, 'd>(&'req self, request: Request<'req, 'd>) -> Self::Output<'req, 'd>
    where
        'd: 'req,
    {
        let body = match request.path() {
            Some(b"/") => fixed::Body::new(b"named"),
            _ => fixed::Body::new(b"missing"),
        };
        Static::new(Code::OK, [], body)
    }
}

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

impl Handler for Lexical<'_> {
    type Egress<'d> = bound::Unbounded;
    type Output<'req, 'd>
        = Static<'d, [Entry<'req>; 1]>
    where
        Self: 'req,
        'd: 'req;

    fn handle<'req, 'd>(&'req self, _: Request<'req, 'd>) -> Self::Output<'req, 'd>
    where
        'd: 'req,
    {
        self.0.set(self.0.get() + 1);
        Static::new(Code::OK, [TEXT], fixed::Body::new(b""))
    }
}

pub struct Construction<'a>(pub &'a Cell<bool>);

impl<O> server::app::Response<O> for Construction<'_> {}
impl<E, O> server::app::Diagnostic<E, O> for Construction<'_> {}

impl<'d> server::runtime::app::Fault<
    'd, dope::manifold::network::wire::Identity, std::convert::Infallible,
    KeyTag<0>, server::runtime::Build<o3::alloc::Error>,
> for Construction<'_> {
    fn construction(&mut self, cause: server::runtime::Build<o3::alloc::Error>) {
        assert_eq!(cause, server::runtime::Build::App(o3::alloc::Error::Overflow));
        self.0.set(true);
    }
}
