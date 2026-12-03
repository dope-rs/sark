use std::{convert::Infallible, pin::Pin};

use dope::core::driver;
use dope::core::driver::Seed;
use dope::core::driver::route::KeyTag;
use dope::manifold::app::receive;
use dope::manifold::network::conn::egress::exec::Fallible;
use dope::manifold::network::conn::slot::types::CloseGate;
use dope::manifold::network::listener::handler::{Application, failures};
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
    type Egress = storage::Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled;
    const NOTIFY: bool = true;
    const TIMING: handler::Timing =
        <App<Echo<'a>> as Application<'w, 'd, KeyTag<0>>>::TIMING;

    fn connection(self: Pin<&Self>, seed: &Seed) -> Result<Self::Conn, Self::Build> {
        Application::<KeyTag<0>>::connection(Pin::new(&self.inner), seed)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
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

    fn activate(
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
    ) {
        Application::activate(Pin::new(&mut self.get_mut().inner), state, conn, driver)
    }

    fn eof(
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
        end: receive::End,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        Application::eof(Pin::new(&mut this.inner), state, conn, end, driver);
        if let Some(ended) = this.ended.take() {
            ended();
        }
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
            Application::receive::<R>(
                Pin::new(&mut this.inner),
                state,
                conn,
                chunk,
                driver,
            )
        });
        received(length, allocs);
        outcome
    }

    fn send(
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
    ) {
        Application::send(Pin::new(&mut self.get_mut().inner), state, conn, driver);
    }
}
