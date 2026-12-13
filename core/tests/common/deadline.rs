use dope_core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    depot::{
        arena::slab::key::{Generation, Handle, Parts},
        capacity::Count,
        heap,
    },
};
use sark_core::manifold::deadline::{
    Phase,
    config::{Config, Window},
    control::{Control, Policy},
    timeline::Transition,
};
use std::{ops::Add, time::Duration};

pub const CONFIG: Config = Config::new(Phase::Total, Positive::from_secs::<100>())
    .with(Phase::Head, Positive::from_secs::<10>())
    .with(Phase::BodyIdle, Positive::from_secs::<5>())
    .with(Phase::Handler, Positive::from_secs::<20>());

pub const HANDLED: [Transition; 6] = [
    Transition::Open,
    Transition::HeadAdmitted,
    Transition::BodyProgress,
    Transition::InputFinished,
    Transition::BodyProgress,
    Transition::HandlerStarted,
];

#[derive(Clone, Copy)]
pub struct Seconds(pub u64);

impl Add<Window> for Seconds {
    type Output = u64;

    fn add(self, window: Window) -> Self::Output {
        self.0.saturating_add(window.0.get().as_secs())
    }
}

pub enum Slots {}

impl Slots {
    pub fn at<'d>(origin: clock::Moment<'d>, secs: u64) -> clock::Moment<'d> {
        origin.moment_at(origin.into_raw() + Duration::from_secs(secs))
    }

    pub fn try_state<'d>(capacity: u32) -> Result<Control<'d, Handle<Self>>, heap::Error> {
        <Config as Policy<'d, Handle<Self>>>::try_state(&CONFIG, Count::new(capacity))
    }

    pub fn key(index: u32) -> Handle<Self> {
        Handle::from_parts(Parts::new(index, Generation::MIN))
    }
}
