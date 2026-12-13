use dope::manifold::network::listener::conn::Id;
use dope::manifold::network::wire::{Identity, open, terminal};
use o3::alloc;
use o3::buffer::segments;
use sark_core::life::session::report::{Event, Sink};
use sark_core::manifold::{Invoke, Route};
use sark_core::route::Schema;
use sark_core::{
    http::{
        field::{self, date::Omit},
        payload::response::dispatch::{
            self,
            route::{Policy, PolicyOf},
        },
    },
    request::Source,
};
use std::convert::Infallible;
use std::fmt;

use std::{
    cell::Cell,
    net::{IpAddr, Ipv4Addr, SocketAddr},
};

use dope::{
    core::{
        driver::{
            route::{KeyTag, table::conn},
            settings,
        },
        io::{socket, socket::option::Switch},
    },
    manifold::{
        app::env::quota,
        network::listener::config::{Flights, Prepared},
    },
    net::{link::egress, tcp},
};
use o3::buffer::resident::bound;
use sark_core::http::payload::{
    fixed,
    response::{Output, Static, headers::Application, status::Code},
};
use sark_h2::server::{
    self,
    app::link,
    runtime::{self, Plan},
    service::Request,
};

use crate::common::headers::TEXT;

pub const ROUTE: u8 = 7;

pub const LISTENER: Prepared<tcp::Tcp> = Prepared {
    bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    connections: conn::Capacity::fixed::<1>(),
    per_ip: Some(quota::PerIp::fixed::<1>()),
    direct_flights: Flights::Minimum,
    backlog: socket::Backlog::fixed::<1>(),
    stream: tcp::StreamConfig {
        recv_buffer_size: None,
        send_buffer_size: None,
        no_delay: Some(Switch::On),
        keep_alive: None,
        keep_alive_idle: None,
        keep_alive_interval: None,
        keep_alive_retries: None,
    },
    transport: socket::Config::for_tcp(Some(socket::Reuse::Port), None),
    egress: egress::Config::DEFAULT,
};

pub const CONFIG: server::Config = server::Config {
    max_request_body_bytes: 0,
    max_request_body_chunks: 0,
    max_connection_body_bytes: 0,
    max_connection_body_chunks: 0,
    max_outbound_bytes: 1,
};

pub struct Lexical<'a>(pub &'a Cell<usize>);

impl Lexical<'_> {
    pub fn try_plan() -> Result<Plan<KeyTag<ROUTE>>, server::ConfigError> {
        Plan::new(
            LISTENER,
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

impl PolicyOf for Lexical<'_> {
    type Stamp = Omit;
    const POLICY: Policy = Policy::PLAIN;
}

impl Route<Self> for Lexical<'_> {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::AtMost<0>;
}

impl<'d, 'value>
    Invoke<
        'd,
        Self,
        &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        Infallible,
    > for Lexical<'_>
{
    type Response<'req>
        = Output<[field::Entry<'req, Application>; 1], fixed::Body<'d>, Static>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
        _: <Request as Schema>::View<
            'req,
            'd,
            O,
            &'value mut Option<segments::raw::Data<'d, Infallible, Infallible>>,
        >,
        state: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        state.0.set(state.0.get() + 1);
        Output::new(Code::OK, [TEXT], fixed::Body::new(b""))
    }
}

pub struct Construction<'a>(pub &'a Cell<Option<runtime::Build<alloc::Error>>>);

impl<C, S, P> Sink<C, S, P> for Construction<'_> {
    fn report<A: fmt::Debug + ?Sized>(&mut self, event: Event<'_, C, S, P, A>) {
        assert!(
            matches!(event, Event::Closed(..)),
            "unexpected failure report"
        );
    }
}

impl<'d> link::Wire<'d, Identity, KeyTag<0>, runtime::Build<alloc::Error>> for Construction<'_> {
    fn open<'w>(&mut self, cause: open::Error<'w, Identity>)
    where
        'd: 'w,
    {
        match *cause.cause() {}
    }

    fn wire<'w>(&mut self, _: Id<'d, KeyTag<0>>, cause: terminal::Error<'w, Identity>)
    where
        'd: 'w,
    {
        match *cause.causes().0 {}
    }

    fn construction(&mut self, cause: runtime::Build<alloc::Error>) {
        self.0.set(Some(cause));
    }
}
