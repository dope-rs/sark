use std::{convert::Infallible, net::SocketAddr, pin::Pin};

use dope::core::driver;
use dope::core::driver::route::KeyTag;
use dope::core::io::socket::{Backlog, option};
use dope::core::random::Seed;
use dope::manifold::ConfigError;
use dope::manifold::app::receive;
use dope::manifold::network::listener::{config, conn, handler};
use dope::manifold::network::listener::handler::{failures, retire, send};
use dope::manifold::network::connection::egress;
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::net::tcp;
use dope::manifold::network::wire;
use dope_test::alloc::Tracker;
use o3::buffer::{bytes, storage};
use sark_ws::server::{ConnState, app::App};

use crate::common::echo::Echo;

pub fn config(
    bind: SocketAddr,
    max: usize,
    send: option::Buffer,
) -> Result<config::Prepared<tcp::Tcp>, ConfigError> {
    config::Config::<tcp::Tcp> {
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
        egress: dope::net::link::egress::Config::shared(dope::net::link::egress::Credit::fixed::<0, 0>()),
    }
    .try_prepare()
}

/// Observes the first completed EOF callback without changing the real app's policy.
pub struct Observed<'a> {
    pub inner: App<Echo<'a>>,
    pub timing: Option<handler::Timing>,
    pub ended: Option<&'a dyn Fn()>,
    pub received: Option<&'a dyn Fn(usize, (usize, usize))>,
}


impl<'d> handler::Application<'d, KeyTag<0>> for Observed<'_> {
    type Conn = ConnState;
    type Build = Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = storage::Shared;
    type EgressTag = ();
    type EgressMode = egress::exec::Fallible;
    type Input = receive::Coupled;
    type Send = send::Run;

    fn connection(self: Pin<&Self>, seed: &Seed) -> Result<Self::Conn, Self::Build> {
        handler::Application::<KeyTag<0>>::connection(Pin::new(&self.inner), seed)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn timing(&self) -> handler::Timing {
        match self.timing {
            Some(timing) => timing,
            None => handler::Application::<KeyTag<0>>::timing(&self.inner),
        }
    }

    fn accept(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
    ) -> receive::Outcome {
        handler::Application::accept(Pin::new(&mut self.get_mut().inner), state, conn)
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> handler::Timeout<'d> {
        handler::Application::timeout(Pin::new(&mut self.get_mut().inner), state, conn, driver)
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, '_, 'd, KeyTag<0>, Self::Wire>,
    ) -> CloseGate {
        handler::Application::close_gate(Pin::new(&self.inner), state, conn)
    }

    fn activate(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        handler::Application::activate(Pin::new(&mut self.get_mut().inner), state, conn, driver)
    }

    fn eof(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        end: receive::End,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        handler::Application::eof(Pin::new(&mut this.inner), state, conn, end, driver);
        if let Some(ended) = this.ended.take() {
            ended();
        }
    }
}

impl<'d> handler::Borrowed<'d, KeyTag<0>> for Observed<'_> {
    fn chunk<R: bytes::TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
        let this = self.get_mut();
        let Some(received) = this.received else {
            return handler::Borrowed::chunk(Pin::new(&mut this.inner), state, conn, chunk, driver);
        };
        let length = chunk.as_ref().len();
        let (outcome, allocations) = Tracker::usage(|| {
            handler::Borrowed::chunk(Pin::new(&mut this.inner), state, conn, chunk, driver)
        });
        received(length, allocations);
        outcome
    }
}

impl<'d> send::Drive<'d, KeyTag<0>> for Observed<'_> {
    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        send::Drive::send(Pin::new(&mut self.get_mut().inner), state, conn, driver);
    }
}
