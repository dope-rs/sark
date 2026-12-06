use std::pin::Pin;

use dope::core::driver::{self, route::Identity, schedule::clock};
use dope::manifold::{
    app::receive,
    network::{listener::conn::Id, wire},
};
use o3::buffer::resident::bound;
use sark_core::{
    life,
    manifold::{schedule, server::drain},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::event,
    server::{
        Connection,
        app::{Capacity, Diagnostic, Error, Layout},
        runtime::input,
        state::Projection,
        task::{self, response::Deadline, timers},
    },
    stream,
};

pub type Ingress<'a, 's, 'w, 'd, F, E, W> = (
    &'a mut Connection<'d, F, E>,
    Option<&'a mut input::raw::Source<'s, 'w, 'd, W>>,
);

/// Header plan and resource layout known before a carrier is constructed.
pub trait Spec<'d, ID: Identity + 'd>: Sized {
    type Failure;
    type Fields: rules::Policy;
    type Evidence: event::Evidence;
    type Egress: bound::Bound + 'd;
    type State;
    type Work: Default;
    type Config;
    const TIMING: bool;
    const FAULT: bool;
    const ARM_AFTER_FLUSH: bool = false;
    type Build;

    fn layout(&self, limits: &Self::Config) -> Layout;

    fn state(&self, capacity: Capacity, limits: &Self::Config) -> Result<Self::State, Self::Build>;

    fn accept<M>(self: Pin<&Self>, owner: Id<'d, ID>, mode: &mut M) -> receive::Outcome
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        mode.observe(life::Event::SessionOpened(owner));
        receive::Outcome::Continue
    }

    fn expire<M, D>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut Projection<'_, 'd, M, D>,
        egress: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
        D: timers::Policy<'d>;

    /// # Safety
    /// Source belongs to this native root and its admitted budget; neither may be replaced.
    unsafe fn drive<'s, 'w, 'work, W, M, P>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        input: Ingress<'_, 's, 'w, 'd, Self::Fields, Self::Evidence, W>,
        workload: &mut Self::Work,
        turn: task::raw::Turn<'_, 'work, 'd, Id<'d, ID>, M, P, Self::Config>,
        driver: &mut driver::Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, Error<Self::Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: Diagnostic<Self::Failure, Id<'d, ID>>;

    fn has_work(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _limits: &Self::Config,
    ) -> bool {
        false
    }

    fn activity(state: &Self::State) -> schedule::Quiescence;

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>;

    fn retired<M>(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        mode.observe(life::Event::SessionClosed(owner));
    }
}
