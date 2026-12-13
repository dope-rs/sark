use std::{ops::Add, time};

use dope_core::driver::schedule::clock;
use o3::base::{Zero, time::Positive};

use crate::manifold::deadline;

/// Validated non-empty windows shared by every protocol adapter.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Config {
    windows: [Option<Window>; Self::COUNT],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    ZeroWindow { source: Zero },
}

#[repr(transparent)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Window(pub Positive);

impl<'d> Add<Window> for clock::Moment<'d> {
    type Output = clock::Deadline<'d>;

    fn add(self, window: Window) -> Self::Output {
        self.clamp_add(window.0)
    }
}

impl Config {
    const COUNT: usize = 5;

    pub const fn new(phase: deadline::Phase, window: Positive) -> Self {
        let mut windows = [None; Self::COUNT];
        windows[phase as usize] = Some(Window(window));
        Self { windows }
    }

    pub fn try_new(phase: deadline::Phase, window: time::Duration) -> Result<Self, Error> {
        let window = Self::validate(window)?;
        Ok(Self::new(phase, window))
    }

    pub const fn with(mut self, phase: deadline::Phase, window: Positive) -> Self {
        self.windows[phase as usize] = Some(Window(window));
        self
    }

    pub fn try_with(self, phase: deadline::Phase, window: time::Duration) -> Result<Self, Error> {
        let window = Self::validate(window)?;
        Ok(self.with(phase, window))
    }

    pub fn deadline<I: Add<Window>>(&self, phase: deadline::Phase, now: I) -> Option<I::Output> {
        Some(now + self.windows[phase as usize]?)
    }

    fn validate(window: time::Duration) -> Result<Positive, Error> {
        match Positive::try_new(window) {
            Ok(window) => Ok(window),
            Err(source) => Err(Error::ZeroWindow { source }),
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Option<Window>>() == std::mem::size_of::<Positive>());
    assert!(std::mem::align_of::<Option<Window>>() == std::mem::align_of::<Positive>());
    assert!(std::mem::size_of::<Config>() == 5 * std::mem::size_of::<Positive>());
    assert!(!std::mem::needs_drop::<Config>());
};
