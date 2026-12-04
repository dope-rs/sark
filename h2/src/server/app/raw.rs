use std::pin::Pin;

use dope::core::driver::{
    self,
    route::Identity,
    schedule::{app::Work, clock, ready},
};
use dope::manifold::{
    app::receive,
    network::{listener::conn::Id, wire},
};
use o3::buffer::{resident, storage::Shared};
use resident::bound;
use sark_core::{
    life,
    manifold::{schedule, server::drain},
};
use sark_http::field::metadata::section::rules;

use crate::{
    ServerRole,
    conn::{event, machine},
    server::{
        app::{Capacity, Diagnostic, Error, Layout},
        runtime::input,
        state::Projection,
        task::{response::Deadline, timers},
    },
    stream,
};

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
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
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
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        source: Option<&mut input::raw::Source<'s, 'w, 'd, W>>,
        workload: &mut Self::Work,
        limits: &Self::Config,
        work: Work<'work, 'd>,
        owner: Id<'d, ID>,
        wake: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
        mode: &mut M,
        report: &mut P,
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
        _native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        _limits: &Self::Config,
    ) -> bool {
        false
    }

    fn activity(state: &Self::State) -> schedule::Quiescence;

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>;

    fn retired<M>(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        mode.observe(life::Event::SessionClosed(owner));
    }
}
