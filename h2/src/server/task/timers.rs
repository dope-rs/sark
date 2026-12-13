use core::convert::Infallible;
use dope::core::driver::schedule::clock;
use o3::buffer::{resident, storage::Shared};
use sark_core::{
    http::field::metadata::section::rules,
    manifold::deadline::{
        Phase, Scheduled,
        control::{self, Change, Extra},
        timeline::Transition,
    },
};

use crate::{
    Key,
    block::Plan,
    conn::{
        event, machine,
        machine::header::{self, Stage},
    },
};

const _: () = assert!(core::mem::size_of::<Option<Key>>() == core::mem::size_of::<u64>());

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Due {
    Exchange { key: Key, phase: Phase },
    Critical,
}

impl From<Infallible> for Due {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

#[derive(Clone, Copy)]
enum Header<'d> {
    Pending {
        observed: header::Header,
        at: clock::Deadline<'d>,
        total: Option<clock::Deadline<'d>>,
    },
    Waiting(Key, clock::Deadline<'d>),
}

#[derive(Default, Clone, Copy)]
pub struct Critical<'d>(Option<Header<'d>>);

impl<'d> Critical<'d> {
    pub fn observe_head<'c, F: rules::Policy, E: event::Evidence>(
        timer: &mut control::Control<'d, Key, Self>,
        conn: &machine::Connection<'c, Plan, F, Shared<resident::State<'c>>, rules::RejectPush, E>,
        now: clock::Moment<'d>,
    ) -> Change {
        let (config, prior) = timer.parts();
        let observed = header::Header::read(conn);
        match (prior.0, observed) {
            (None, None) => return Change::Unchanged,
            (Some(Header::Pending { observed: old, .. }), Some(next)) if old == next => {
                return Change::Unchanged;
            }
            _ => {}
        }
        if observed.is_none()
            && let Some((key, Some(at))) = prior.opening()
            && header::Header::has_head(conn, key)
        {
            if matches!(prior.0, Some(Header::Waiting(..))) {
                return Change::Unchanged;
            }
            return timer.observe(Self(Some(Header::Waiting(key, at))), None, None);
        }
        let removed = if let Some(Header::Pending { observed: old, .. }) = prior.0
            && old.stage == Stage::Other
            && let Some(key) = old.exchange
            && observed.is_none_or(|next| next.exchange != Some(key))
            && !conn.state().streams().has_owner(key)
        {
            Some(key)
        } else {
            None
        };
        let mut ended = None;
        let mut next = None;
        if let Some(observed) = observed {
            let head = config.deadline(Phase::Head, now);
            let total = match (observed.stage, observed.exchange) {
                (Stage::Initial, Some(_)) => config.deadline(Phase::Total, now),
                (Stage::Other, Some(key)) if head.is_some() => {
                    ended = Some((key, Phase::BodyIdle));
                    None
                }
                _ => None,
            };
            if let Some(at) = Scheduled::first(head, total) {
                next = Some(Header::Pending {
                    observed,
                    at,
                    total,
                });
            }
        }
        timer.observe(Self(next), removed, ended)
    }
}

impl<'d> Extra<'d, Key> for Critical<'d> {
    type Due = Due;

    fn alarm(&self) -> Option<(clock::Deadline<'d>, Due)> {
        match self.0? {
            Header::Pending { at, .. } => Some((at, Due::Critical)),
            Header::Waiting(key, at) => Some((
                at,
                Due::Exchange {
                    key,
                    phase: Phase::Total,
                },
            )),
        }
    }

    fn opening(&self) -> Option<(Key, Option<clock::Deadline<'d>>)> {
        match self.0? {
            Header::Pending {
                observed, total, ..
            } if observed.stage == Stage::Initial => Some((observed.exchange?, total)),
            Header::Waiting(key, at) => Some((key, Some(at))),
            _ => None,
        }
    }

    fn step(&self, key: Key, step: Transition) -> Transition {
        if step == Transition::HeadAdmitted
            && let Some(Header::Pending { observed, .. }) = self.0
            && observed.stage == Stage::Other
            && observed.exchange == Some(key)
        {
            Transition::InputAdmitted
        } else {
            step
        }
    }

    fn expired(&mut self, control::Due { key, phase }: control::Due<Key>) -> Due {
        match self.0 {
            Some(Header::Pending { observed, .. }) if observed.exchange == Some(key) => {
                return Due::Critical;
            }
            Some(Header::Waiting(owner, _)) if owner == key => self.0 = None,
            _ => {}
        }
        Due::Exchange { key, phase }
    }
}
