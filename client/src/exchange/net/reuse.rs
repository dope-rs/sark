use std::{mem::size_of, time};

use dope::core::driver::schedule::clock;
use dope_fiber::reply::order::Depth;
use o3::base::time::Positive;
use sark_core::http::h1::framing;

const KEEP_ALIVE_MARGIN: time::Duration = time::Duration::from_secs(1);

#[derive(Default)]
#[repr(transparent)]
pub struct Reuse {
    pub(super) pending: Option<Positive>,
}

const _: () = assert!(size_of::<Reuse>() == size_of::<time::Duration>());

/// The locally-authoritative upper bound for an idle connection lease.
/// Peer persistence metadata may only shorten this budget.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Policy {
    maximum: Option<Positive>,
}

impl Policy {
    pub(super) fn new(maximum: time::Duration) -> Self {
        Self {
            maximum: Positive::try_new(maximum).ok(),
        }
    }

    pub(super) fn available<'d>(self, clock: clock::Clock<'_, 'd>) -> Admission<'d> {
        match self.maximum {
            None => Admission::Fresh,
            Some(budget) => Admission::Idle(Lease::new(clock.now(), budget)),
        }
    }

    pub(super) fn admit(self, control: framing::Control) -> Option<Positive> {
        let maximum = self.maximum?;
        if !control.is_reusable() {
            return None;
        }
        let Some(seconds) = control.timeout() else {
            return Some(maximum);
        };
        let peer = time::Duration::from_secs(seconds).saturating_sub(KEEP_ALIVE_MARGIN);
        Positive::try_new(maximum.get().min(peer)).ok()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lease<'d> {
    since: clock::Moment<'d>,
    budget: Positive,
}

impl<'d> Lease<'d> {
    const fn new(since: clock::Moment<'d>, budget: Positive) -> Self {
        Self { since, budget }
    }

    fn is_live(self, now: clock::Moment<'d>) -> bool {
        now.clamp_since(self.since) < self.budget.get()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission<'d> {
    Reserved,
    Fresh,
    Active,
    Idle(Lease<'d>),
    Sealed,
}

pub(super) enum Claim {
    Ready,
    Expired,
    Unavailable,
}

impl<'d> Admission<'d> {
    pub(super) const fn can_queue(self) -> bool {
        matches!(self, Self::Fresh | Self::Active | Self::Idle(_))
    }

    pub(super) const fn idle_window(self) -> Option<Positive> {
        match self {
            Self::Idle(lease) => Some(lease.budget),
            Self::Reserved | Self::Fresh | Self::Active | Self::Sealed => None,
        }
    }

    pub(super) fn claim(
        self,
        now: &mut Option<clock::Moment<'d>>,
        clock: clock::Clock<'_, 'd>,
    ) -> Claim {
        match self {
            Self::Fresh | Self::Active => Claim::Ready,
            Self::Idle(lease) if lease.is_live(*now.get_or_insert_with(|| clock.now())) => {
                Claim::Ready
            }
            Self::Idle(_) => Claim::Expired,
            Self::Reserved | Self::Sealed => Claim::Unavailable,
        }
    }

    pub(super) const fn submitted(self, policy: Policy) -> Self {
        match self {
            Self::Sealed => Self::Sealed,
            Self::Fresh | Self::Reserved if policy.maximum.is_none() => Self::Sealed,
            Self::Fresh | Self::Reserved | Self::Active | Self::Idle(_) => Self::Active,
        }
    }

    pub(super) fn released(self, policy: Policy, clock: clock::Clock<'_, 'd>) -> Self {
        match self {
            Self::Reserved => policy.available(clock),
            state => state,
        }
    }

    pub(super) fn completed(
        self,
        budget: Option<Positive>,
        depth: Depth,
        clock: clock::Clock<'_, 'd>,
    ) -> Self {
        if matches!(self, Self::Sealed) {
            return Self::Sealed;
        }
        let Some(budget) = budget else {
            return Self::Sealed;
        };
        if depth != Depth::ZERO {
            Self::Active
        } else {
            Self::Idle(Lease::new(clock.now(), budget))
        }
    }
}
