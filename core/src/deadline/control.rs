use core::{convert::Infallible, fmt};

use dope_core::driver::schedule::clock;
use o3::depot::{
    capacity,
    heap::{self, keyed},
    map,
};

use crate::{
    deadline::{
        Action, Agenda, Book, Lane, Phase, Poll, Scheduled,
        config::Config,
        staging::{Fit, Staging},
        timeline::{Timeline, Transition},
    },
    life::{self, audit, exchange},
    manifold,
};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Change {
    Unchanged,
    Changed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Due<K> {
    pub key: K,
    pub phase: Phase,
}

impl<K> From<Infallible> for Due<K> {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

#[derive(Clone, Copy, Default)]
pub struct Disabled;

pub trait Policy<'d, K> {
    type State: State<'d, K, Due: Into<Due<K>>>;

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error>;
}

pub trait State<'d, K> {
    const ENABLED: bool;
    type Due;

    fn transition(
        &mut self,
        key: K,
        change: Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>>;
    fn config(&self) -> Option<&Config>;
    fn is_fresh(&self, key: K) -> bool;
    fn admit(&mut self, key: K, draft: Draft<'d>) -> Result<Change, keyed::Error<K>>;
    fn set_total(&mut self, key: K, at: clock::Deadline<'d>) -> Result<(), keyed::Error<K>>;
    fn cancel(&mut self, key: K) -> Change;
    fn deadline(&self) -> Option<clock::Deadline<'d>>;
    fn poll_due(&mut self, now: clock::Moment<'d>) -> Poll<Self::Due>;
}

pub trait Transitions<K> {
    const ENABLED: bool;

    fn transition(&mut self, key: K, step: Transition);
    fn cancel(&mut self, key: K);
}

pub struct Control<'d, K: manifold::raw::Key> {
    config: Config,
    book: Agenda<K, clock::Deadline<'d>, Infallible>,
}

#[derive(Clone, Copy)]
pub struct Draft<'d>(Timeline<clock::Deadline<'d>>);

pub struct Project<'a, 'd, M, S, K> {
    pub mode: &'a mut M,
    state: &'a mut S,
    now: clock::Moment<'d>,
    change: Change,
    error: Option<keyed::Error<K>>,
    staged: Staging<K>,
}

impl<'d, K> Policy<'d, K> for Disabled {
    type State = ();

    fn try_state(&self, _: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(())
    }
}

impl<'d, K: manifold::raw::Key> Policy<'d, K> for Config {
    type State = Control<'d, K>;

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(Control {
            config: *self,
            book: Agenda::try_new(capacity)?,
        })
    }
}

impl<'d, K> State<'d, K> for () {
    const ENABLED: bool = false;
    type Due = Infallible;

    fn transition(
        &mut self,
        _: K,
        _: Transition,
        _: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>> {
        Ok(Change::Unchanged)
    }

    fn config(&self) -> Option<&Config> {
        None
    }

    fn is_fresh(&self, _: K) -> bool {
        false
    }

    fn admit(&mut self, _: K, _: Draft<'d>) -> Result<Change, keyed::Error<K>> {
        Ok(Change::Unchanged)
    }

    fn set_total(&mut self, _: K, _: clock::Deadline<'d>) -> Result<(), keyed::Error<K>> {
        Ok(())
    }

    fn cancel(&mut self, _: K) -> Change {
        Change::Unchanged
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        None
    }

    fn poll_due(&mut self, _: clock::Moment<'d>) -> Poll<Self::Due> {
        Poll::Idle
    }
}

impl<'d> Draft<'d> {
    pub(super) const EMPTY: Self = Self(Timeline::EMPTY);

    pub(super) fn step(&mut self, config: &Config, change: Transition, now: clock::Moment<'d>) {
        let vacant = self.0.next().is_none();
        match change {
            Transition::BodyProgress if vacant => {}
            Transition::BodyProgress => {
                self.0.progress(config, now);
            }
            change => {
                if vacant {
                    self.0 = Timeline::EMPTY;
                }
                self.0.apply(config, change, now);
            }
        }
    }
}

impl<'d, K: manifold::raw::Key> Control<'d, K> {
    pub fn window(&self, phase: Phase, now: clock::Moment<'d>) -> Option<clock::Deadline<'d>> {
        self.config.deadline(phase, now)
    }

    pub fn cancel_phase(&mut self, key: K, phase: Phase) {
        Book::cancel_one(&mut self.book, key, Action::Expire(phase));
    }

    pub fn since(&self, before: Option<clock::Deadline<'d>>) -> Change {
        if before == State::deadline(self) {
            Change::Unchanged
        } else {
            Change::Changed
        }
    }
}

impl<'d, K: manifold::raw::Key> State<'d, K> for Control<'d, K> {
    const ENABLED: bool = true;
    type Due = Due<K>;

    fn transition(
        &mut self,
        key: K,
        change: Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>> {
        let before = State::deadline(self);
        self.book.transition(key, &self.config, change, now)?;
        Ok(self.since(before))
    }

    fn config(&self) -> Option<&Config> {
        Some(&self.config)
    }

    fn is_fresh(&self, _: K) -> bool {
        true
    }

    fn admit(&mut self, key: K, draft: Draft<'d>) -> Result<Change, keyed::Error<K>> {
        let phases = draft.0;
        let Some(next) = phases.next() else {
            return Ok(Change::Unchanged);
        };
        let before = State::deadline(self);
        let next = Scheduled::expire(next.at, next.phase);
        let lane = Lane { phases, wake: None };
        match self.book.heap.try_entry(key)? {
            map::Entry::Vacant(mut row) => {
                *row.resident() = lane;
                row.insert(next);
            }
            map::Entry::Occupied(mut row) => {
                *row.resident() = lane;
                row.replace(next);
            }
        }
        Ok(self.since(before))
    }

    fn set_total(&mut self, key: K, at: clock::Deadline<'d>) -> Result<(), keyed::Error<K>> {
        Book::schedule(&mut self.book, key, Scheduled::expire(at, Phase::Total))
    }

    fn cancel(&mut self, key: K) -> Change {
        if Book::cancel(&mut self.book, key).is_earliest() {
            Change::Changed
        } else {
            Change::Unchanged
        }
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        Book::peek(&self.book).map(|entry| entry.1.at)
    }

    fn poll_due(&mut self, now: clock::Moment<'d>) -> Poll<Self::Due> {
        match Book::poll_due(&mut self.book, now.into()) {
            Poll::Idle => Poll::Idle,
            Poll::Renewed => Poll::Renewed,
            Poll::Expired(expired) => match expired.scheduled.action {
                Action::Expire(phase) => Poll::Expired(Due {
                    key: expired.key,
                    phase,
                }),
                Action::Wake(never) => match never {},
            },
        }
    }
}

impl<'a, 'd, M, S, K> Project<'a, 'd, M, S, K>
where
    S: State<'d, K>,
    K: Copy + Eq,
{
    pub fn new(mode: &'a mut M, state: &'a mut S, now: clock::Moment<'d>) -> Self {
        Self {
            mode,
            state,
            now,
            change: Change::Unchanged,
            error: None,
            staged: Staging::EMPTY,
        }
    }

    pub fn finish(mut self) -> (Change, Option<keyed::Error<K>>) {
        self.flush();
        (self.change, self.error)
    }

    pub fn state(&mut self) -> Option<(&mut S, clock::Moment<'d>)> {
        self.flush();
        S::ENABLED.then_some((&mut *self.state, self.now))
    }

    pub fn apply(&mut self, result: Result<Change, keyed::Error<K>>) {
        match result {
            Ok(Change::Changed) => self.change = Change::Changed,
            Ok(Change::Unchanged) => {}
            Err(error) => self.error = Some(error),
        }
    }

    pub fn poll_due(&mut self) -> Poll<S::Due> {
        if !S::ENABLED {
            return Poll::Idle;
        }
        self.flush();
        let result = self.state.poll_due(self.now);
        if !matches!(result, Poll::Idle) {
            self.change = Change::Changed;
        }
        result
    }

    fn flush(&mut self) {
        if S::ENABLED {
            let (_, result) = self.staged.flush(self.state, self.now);
            self.apply(result);
        }
    }

    fn is_opening(state: &S, key: K, step: Transition) -> bool {
        step == Transition::Open && state.is_fresh(key)
    }

    fn settle(&mut self, key: K, step: Transition) {
        let (seat, flushed) = self.staged.flush(self.state, self.now);
        let stepped = if Self::is_opening(self.state, key, step) {
            seat.start(key, step);
            Ok(Change::Unchanged)
        } else {
            self.state.transition(key, step, self.now)
        };
        self.apply(flushed);
        self.apply(stepped);
    }
}

impl<'d, M, S, K> Transitions<K> for Project<'_, 'd, M, S, K>
where
    S: State<'d, K>,
    K: Copy + Eq,
{
    const ENABLED: bool = S::ENABLED;

    fn transition(&mut self, key: K, step: Transition) {
        if !S::ENABLED {
            return;
        }
        match self.staged.append(key, step) {
            Fit::Kept => {}
            Fit::Vacant(seat) if Self::is_opening(self.state, key, step) => seat.start(key, step),
            Fit::Vacant(_) | Fit::Held => self.settle(key, step),
        }
    }

    fn cancel(&mut self, key: K) {
        if !S::ENABLED {
            return;
        }
        self.flush();
        if self.state.cancel(key) == Change::Changed {
            self.change = Change::Changed;
        }
    }
}

impl<K> Transitions<K> for Infallible {
    const ENABLED: bool = false;

    fn transition(&mut self, _: K, _: Transition) {
        match *self {}
    }

    fn cancel(&mut self, _: K) {
        match *self {}
    }
}

impl<'d, C, M, S, K> life::Mode<C, K> for Project<'_, 'd, M, S, K>
where
    C: Copy,
    M: life::Mode<C, K>,
    S: State<'d, K>,
    K: Copy + Eq,
{
    const ENABLED: bool = M::ENABLED;

    type Retention = M::Retention;
    type Observer = Self;

    type Body<'a>
        = M::Body<'a>
    where
        Self: 'a,
        C: 'a,
        K: 'a;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        Some(self)
    }

    fn audit<F>(&mut self, conn: C, project: F)
    where
        F: FnOnce() -> audit::Snapshot,
    {
        self.mode.audit(conn, project);
    }

    fn body<'a>(&'a mut self, exchange: exchange::Id<C, K>) -> Self::Body<'a>
    where
        C: 'a,
        K: 'a,
    {
        self.mode.body(exchange)
    }
}

impl<'d, C, M, S, K> life::Observer<C, K> for Project<'_, 'd, M, S, K>
where
    C: Copy,
    M: life::Mode<C, K>,
    S: State<'d, K>,
    K: Copy + Eq,
{
    fn observe(&mut self, event: life::Event<C, K>) {
        if S::ENABLED
            && let Some((exchange, step)) = Transition::of(event)
        {
            Transitions::transition(self, exchange.stream(), step);
        }
        self.mode.observe(event);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        if let Some(observer) = self.mode.observer() {
            life::Observer::diagnostic(observer, cause);
        }
    }

    fn audit(&mut self, conn: C, state: audit::Snapshot) {
        if let Some(observer) = self.mode.observer() {
            life::Observer::audit(observer, conn, state);
        }
    }
}
