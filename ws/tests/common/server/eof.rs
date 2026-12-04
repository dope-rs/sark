use std::net::IpAddr;
use std::{convert::Infallible, pin::Pin};

use dope::core::driver;
use dope::core::driver::Seed;
use dope::core::driver::route::KeyTag;
use dope::manifold::app::receive;
use dope::manifold::network::conn::egress::exec::Fallible;
use dope::manifold::network::conn::slot::types::CloseGate;
use dope::manifold::network::listener::handler::{Application, events, failures};
use dope::manifold::network::listener::{conn, handler};
use dope::manifold::network::wire;
use dope_test::alloc::Tracker;
use o3::buffer::{bytes, storage};
use sark_ws::server::{ConnState, app::App};

use crate::common::echo::Echo;

/// Observes the first completed EOF callback without changing the real app's policy.
pub struct Observed<'a> {
    pub inner: App<Echo<'a>>,
    pub ended: Option<&'a dyn Fn()>,
    pub received: Option<&'a dyn Fn(usize, (usize, usize))>,
}

impl<'a, 'w, 'd: 'w> Application<'w, 'd, KeyTag<0>> for Observed<'a> {
    type Conn = ConnState;
    type Build = Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled;
    const NOTIFY: bool = true;
    const TIMING: handler::Timing = <App<Echo<'a>> as Application<'w, 'd, KeyTag<0>>>::TIMING;

    fn connection(
        self: Pin<&Self>,
        seed: &Seed,
        peer: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Application::<KeyTag<0>>::connection(Pin::new(&self.inner), seed, peer)
    }

    fn accept(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Self::Wire,
            Self::Egress,
            Self::EgressTag,
            Self::EgressMode,
        >,
    ) -> receive::Outcome {
        Application::accept(Pin::new(&mut self.get_mut().inner), state, conn)
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Self::Wire,
            Self::Egress,
            Self::EgressTag,
            Self::EgressMode,
        >,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        Application::timeout(Pin::new(&mut self.get_mut().inner), state, conn, driver)
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &Self::Conn,
        conn: conn::Ref<'_, 'w, 'd, KeyTag<0>, Self::Wire>,
    ) -> CloseGate {
        Application::close_gate(Pin::new(&self.inner), state, conn)
    }

    fn receive<'call, R: bytes::TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Self::Wire,
            Self::Egress,
            Self::EgressTag,
            Self::EgressMode,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        let Some(received) = this.received else {
            return Application::receive::<R>(
                Pin::new(&mut this.inner),
                state,
                conn,
                chunk,
                driver,
            );
        };
        let length = chunk.as_ref().len();
        let (outcome, allocs) = Tracker::usage(|| {
            Application::receive::<R>(Pin::new(&mut this.inner), state, conn, chunk, driver)
        });
        received(length, allocs);
        outcome
    }
}

impl<'a, 'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for Observed<'a> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut ConnState,
        conn: conn::Ctx<'_, 'w, 'd, KeyTag<0>, wire::Identity, storage::Shared, (), Fallible>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match reason {
            events::Wake::Activate => events::Wake::Activate.dispatch::<KeyTag<0>, _>(
                Pin::new(&mut self.get_mut().inner),
                state,
                conn,
                driver,
            ),
            events::Wake::Sent => {
                events::Wake::Sent.dispatch::<KeyTag<0>, _>(
                    Pin::new(&mut self.get_mut().inner),
                    state,
                    conn,
                    driver,
                );
            }
            events::Wake::Eof(end) => {
                let this = self.get_mut();
                events::Wake::Eof(end).dispatch::<KeyTag<0>, _>(
                    Pin::new(&mut this.inner),
                    state,
                    conn,
                    driver,
                );
                if let Some(ended) = this.ended.take() {
                    ended();
                }
            }
            _ => {}
        }
    }
}
