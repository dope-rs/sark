use dope::core::dope_sys::io::reactor::event;
use std::{convert::Infallible, fmt, net::SocketAddr};

use dope::core::driver::life::creation::Cause;
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor;
use dope::core::executor::session::{self, Session};
use dope::core::io::socket;
use dope::core::io::socket::{Backlog, option};
use dope::manifold::app::{creation, env, receive};
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::listener::{config, handler};
use dope::manifold::network::{listener, wire};
use dope::manifold::timing::Throughput;
use dope::net::link::egress;
use dope::net::tcp;
use dope::runtime::random::HashState;
use dope_test::harness::GUARD;
use sark_ws::server::{self, app};

pub mod eof;

#[derive(Debug)]
pub enum Build {
    Config(server::ConfigError),
    Layout(errors::Claim),
}

pub struct Plan {
    config: config::Prepared<tcp::Tcp>,
    layout: settings::Config,
    pub timing: handler::Timing,
}

impl TryFrom<config::Prepared<tcp::Tcp>> for Plan {
    type Error = errors::Claim;

    fn try_from(config: config::Prepared<tcp::Tcp>) -> Result<Self, Self::Error> {
        let layout = Needs::from_tree(&Layout::<KeyTag<0>, receive::Coupled>::new(
            config.connections(),
        ))
        .and_then(|needs| needs.resolve::<Throughput>())?;
        Ok(Self {
            config,
            layout,
            timing: handler::Timing::Disabled,
        })
    }
}

impl Plan {
    pub fn try_direct(bind: SocketAddr, max: usize, send: option::Buffer) -> Result<Self, Build> {
        let config = config::Config::<tcp::Tcp> {
            bind,
            max_connections: max,
            per_ip: None,
            backlog: Backlog::fixed::<2>(),
            direct_flights: 1.into(),
            stream: tcp::StreamConfig {
                send_buffer_size: Some(send),
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            transport: Default::default(),
            egress: egress::Config::shared(egress::Credit::fixed::<0, 0>()),
        }
        .try_prepare()
        .map_err(server::ConfigError::Listener)
        .map_err(Build::Config)?;
        Self::try_from(config).map_err(Build::Layout)
    }

    pub fn try_new<H: app::Sink>(
        config: server::Config,
        handler: H,
    ) -> Result<(Self, app::App<H>), Build> {
        let (config, app) = config.prepare(handler).map_err(Build::Config)?;
        let plan = Self::try_from(config).map_err(Build::Layout)?;
        Ok((plan, app))
    }

    pub fn layout(&self) -> settings::Config {
        self.layout
    }

    pub fn run<A, C, R, Report: event::Report<Event = crate::common::Reported>>(
        self,
        app: A,
        bound: socket::Listener,
        context: C,
        body: impl for<'watch, 'app, 'env, 'd> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                listener::Listener<
                    'watch,
                    'd,
                    'd,
                    KeyTag<0>,
                    A,
                    env::Bundle<tcp::Tcp, wire::Identity, Throughput>,
                >,
                Report,
                C::Shutdown,
            >,
            listener::Wait<'watch, 'd>,
        ) -> R,
        policy: &mut Report,
        finish: impl for<'e> FnOnce(
            Result<
                Result<
                    (
                        Result<R, session::Error<R, <C::Shutdown as executor::Startup>::Error>>,
                        Option<listener::AcceptError>,
                    ),
                    creation::Error,
                >,
                Cause<'e, &'e Infallible>,
            >,
        ),
    ) where
        C: executor::Build,
        <C::Shutdown as executor::Startup>::Error: fmt::Debug,
        for<'d> A: handler::Application<'d, 'd, KeyTag<0>, Wire = wire::Identity, Input = receive::Coupled>,
    {
        let Self {
            config,
            layout,
            timing,
        } = self;
        context.run(
            layout,
            (),
            (config, app, bound, body, timing),
            policy,
            |(config, app, bound, body, timing), _, core| {
                let install = listener::Install::<
                    KeyTag<0>,
                    env::Bundle<tcp::Tcp, wire::Identity, Throughput>,
                    _,
                >::new(config, wire::Identity)
                .with_bound(Some(bound))
                .with_timing(timing);
                let hash = HashState::new(&core.driver(), listener::Domain::for_listener(0));
                let prepared = install.prepare(hash, &mut core.driver())?;
                let mut watch = listener::Watch::new();
                let result = {
                    let (watch, wait) = watch.split();
                    let native = prepared.build(app, watch, &mut core.driver())?;
                    Session::run_for(core, native, GUARD, |app| body(app, wait))
                };
                Ok((result, watch.error()))
            },
            finish,
        )
    }
}
