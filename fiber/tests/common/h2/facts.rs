use dope_fiber::task::time::sleep::TimerExt as _;
use std::{cell::Cell, rc::Rc, time::Duration};

use dope::core::driver::schedule::clock::timer::{Timer, delay};
use dope_fiber::task::Fiber;
use o3::buffer::{
    storage,
    write::{self, SpareExt as _},
};

use crate::common::chunks::Trace;

pub const ROUTE: u8 = 0;

#[derive(Default)]
pub struct State {
    pub ingress: Option<Ingress>,
    pub guard: Option<GuardProbe>,
    pub body: Cell<Option<storage::Shared>>,
    pub header: Cell<Option<[u8; 28]>>,
    pub invalid: Cell<bool>,
    pub sleep: Cell<Option<delay::Error>>,
    pub stream: Rc<Trace>,
    pub duplex_drops: Cell<usize>,
}

impl State {
    pub fn observed(&self) -> (bool, Option<delay::Error>) {
        (self.invalid.get(), self.sleep.get())
    }

    pub fn with_guard(guard: GuardProbe) -> Self {
        Self {
            guard: Some(guard),
            ..Self::default()
        }
    }

    pub fn guard_counts(&self) -> Option<(usize, usize)> {
        self.guard
            .as_ref()
            .map(|guard| (guard.checks.get(), guard.handlers.get()))
    }

    pub fn try_body() -> Result<Self, storage::AllocError> {
        let mut body = storage::Owned::try_with(2 * 1024 * 1024)?;
        let mut spare = body.spare();
        spare.fill(0x6b);
        write::Commit::commit(spare);
        Ok(Self {
            body: Cell::new(Some(body.freeze())),
            ..Self::default()
        })
    }

    pub fn delay<'d>(&self, timer: Timer<'d>, duration: Duration) -> impl Fiber<'d, Output = ()> {
        sark_fiber::fiber! { '_ => async move {
            match timer.sleep(duration) {
                Ok(sleep) => sleep.await,
                Err(error) => {
                    if self.sleep.get().is_none() {
                        self.sleep.set(Some(error));
                    }
                }
            }
        } }
    }
}

#[derive(Default)]
pub struct GuardProbe {
    pub checks: Cell<usize>,
    pub handlers: Cell<usize>,
    pub padded: bool,
}

pub struct Ingress {
    pub flood_started: Cell<usize>,
    pub probe_seen_at: Cell<usize>,
}

/// Packed diagnostic identity emitted by the original H2 stream key.
#[derive(Clone, Copy, Debug)]
pub struct Identity(u64);

impl From<u64> for Identity {
    fn from(identity: u64) -> Self {
        Self(identity)
    }
}

impl Identity {
    pub const fn wire(self) -> u64 {
        self.0 >> 32
    }
}
