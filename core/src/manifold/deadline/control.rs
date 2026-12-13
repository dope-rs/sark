use core::{convert::Infallible, fmt};

use dope_core::driver::schedule::clock;
use o3::{
    buffer::hold,
    depot::{
        capacity,
        heap::{self, keyed},
    },
};

use crate::{
    life::{self, audit, exchange},
    manifold::{
        self,
        deadline::{
            Action, Agenda, Book, Expired, Lane, Phase, Poll, Scheduled,
            config::Config,
            staging::{Draft, Fit, Staging, Store},
            timeline::Transition,
        },
    },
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

impl<K, P> From<Expired<K, P, Infallible>> for Due<K> {
    fn from(expired: Expired<K, P, Infallible>) -> Self {
        let Action::Expire(phase) = expired.scheduled.action;
        Self {
            key: expired.key,
            phase,
        }
    }
}

impl<K> From<Infallible> for Due<K> {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

#[derive(Clone, Copy, Default)]
pub struct Disabled;

pub trait Extra<'d, K>: Default {
    type Due: From<Infallible>;

    fn alarm(&self) -> Option<(clock::Deadline<'d>, Self::Due)> {
        None
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        Some(self.alarm()?.0)
    }

    fn opening(&self) -> Option<(K, Option<clock::Deadline<'d>>)> {
        None
    }

    fn step(&self, _: K, step: Transition) -> Transition {
        step
    }

    fn expired(&mut self, row: Due<K>) -> Self::Due;
}

impl<K> Extra<'_, K> for () {
    type Due = Due<K>;

    fn expired(&mut self, row: Due<K>) -> Self::Due {
        row
    }
}

pub trait Policy<'d, K: manifold::Key, H: Extra<'d, K> = ()> {
    type State: State<'d, K, Due: Into<H::Due>>;

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error>;

    fn controller(_: &mut Self::State) -> Option<&mut Control<'d, K, H>> {
        None
    }
}

pub trait State<'d, K> {
    const ENABLED: bool;
    type Due;
    type Staged: Store<K>;

    fn transition(
        &mut self,
        key: K,
        change: Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>>;
    fn admit(
        &mut self,
        key: K,
        draft: Draft,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>>;
    fn discard(&mut self, _: K) -> Change {
        Change::Unchanged
    }
    fn cancel(&mut self, key: K) -> Change;
    fn deadline(&self) -> Option<clock::Deadline<'d>>;
    fn poll_due<const RETIRE: bool>(&mut self, now: clock::Moment<'d>) -> Poll<Self::Due>;
}

pub trait Transitions<K> {
    const ENABLED: bool;

    fn transition(&mut self, key: K, step: Transition);
    fn cancel(&mut self, key: K);
}

pub struct Control<'d, K: manifold::Key, H = ()> {
    config: Config,
    book: Agenda<K, clock::Deadline<'d>, Infallible>,
    extra: H,
}

pub struct Project<'a, 'd, M, S: State<'d, K>, K> {
    pub mode: &'a mut M,
    state: &'a mut S,
    now: clock::Moment<'d>,
    change: Change,
    error: Option<keyed::Error<K>>,
    staged: S::Staged,
}

impl<'d, K: manifold::Key, H: Extra<'d, K>> Policy<'d, K, H> for Disabled {
    type State = ();

    fn try_state(&self, _: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(())
    }
}

impl<'d, K: manifold::Key, H: Extra<'d, K>> Policy<'d, K, H> for Config {
    type State = Control<'d, K, H>;

    fn controller(state: &mut Self::State) -> Option<&mut Self::State> {
        Some(state)
    }

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(Control {
            config: *self,
            book: Agenda::try_new(capacity)?,
            extra: H::default(),
        })
    }
}

impl<'d, K> State<'d, K> for () {
    const ENABLED: bool = false;
    type Due = Infallible;
    type Staged = ();

    fn transition(
        &mut self,
        _: K,
        _: Transition,
        _: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>> {
        Ok(Change::Unchanged)
    }

    fn admit(&mut self, _: K, _: Draft, _: clock::Moment<'d>) -> Result<Change, keyed::Error<K>> {
        Ok(Change::Unchanged)
    }

    fn cancel(&mut self, _: K) -> Change {
        Change::Unchanged
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        None
    }

    fn poll_due<const RETIRE: bool>(&mut self, _: clock::Moment<'d>) -> Poll<Self::Due> {
        Poll::Idle
    }
}

impl Change {
    pub(super) fn since<T: Eq>(before: Option<T>, after: Option<T>) -> Self {
        if before == after {
            Self::Unchanged
        } else {
            Self::Changed
        }
    }
}

impl<'d, K: manifold::Key, H: Extra<'d, K>> Control<'d, K, H> {
    pub fn parts(&self) -> (&Config, &H) {
        (&self.config, &self.extra)
    }

    pub fn observe(&mut self, extra: H, removed: Option<K>, ended: Option<(K, Phase)>) -> Change {
        let mut root = self.book.root();
        let before = Scheduled::first(root, self.extra.deadline());
        self.extra = extra;
        if let Some(key) = removed {
            self.book.cancel(key);
        }
        if let Some((key, phase)) = ended {
            self.book.cancel_one(key, Action::Expire(phase));
        }
        if removed.is_some() || ended.is_some() {
            root = self.book.root();
        }
        Change::since(before, Scheduled::first(root, self.extra.deadline()))
    }
}

impl<'d, K: manifold::Key, H: Extra<'d, K>> State<'d, K> for Control<'d, K, H> {
    const ENABLED: bool = true;
    type Due = H::Due;
    type Staged = Staging<K>;

    fn transition(
        &mut self,
        key: K,
        change: Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>> {
        if change == Transition::BodyProgress {
            self.book.transition(key, &self.config, change, now)?;
            return Ok(Change::Unchanged);
        }
        let before = self.deadline();
        if change == Transition::Open
            && let Some((owner, total)) = self.extra.opening()
            && owner == key
        {
            if let Some(at) = total {
                self.book
                    .schedule(key, Scheduled::expire(at, Phase::Total))?;
            }
            self.extra = H::default();
        } else {
            self.book
                .transition(key, &self.config, self.extra.step(key, change), now)?;
        }
        Ok(Change::since(before, self.deadline()))
    }

    fn admit(
        &mut self,
        key: K,
        draft: Draft,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<K>> {
        draft.admit(key, now, &self.config, &mut self.book, &mut self.extra)
    }

    fn discard(&mut self, key: K) -> Change {
        match self.extra.opening() {
            Some((owner, _)) if owner == key => self.observe(H::default(), None, None),
            _ => Change::Unchanged,
        }
    }

    fn cancel(&mut self, key: K) -> Change {
        if let Some(at) = self.extra.deadline() {
            let before = Scheduled::first(Some(at), self.book.root());
            if self.book.cancel(key).is_earliest() {
                return Change::since(before, Scheduled::first(Some(at), self.book.root()));
            }
        } else if self.book.cancel(key).is_earliest() {
            return Change::Changed;
        }
        Change::Unchanged
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        Scheduled::first(self.book.root(), self.extra.deadline())
    }

    fn poll_due<const RETIRE: bool>(&mut self, now: clock::Moment<'d>) -> Poll<Self::Due> {
        let (until, alarm) = match self.extra.alarm() {
            Some((at, due)) if at <= now => (at, Some(due)),
            _ => (now.into(), None),
        };
        match Lane::poll::<_, RETIRE, _>(&mut self.book.heap, until) {
            Poll::Idle => match alarm {
                Some(due) => {
                    self.extra = H::default();
                    Poll::Expired(due)
                }
                None => Poll::Idle,
            },
            Poll::Renewed => Poll::Renewed,
            Poll::Expired(due) => Poll::Expired(self.extra.expired(due)),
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
            staged: S::Staged::EMPTY,
        }
    }

    pub fn finish(mut self) -> (Change, Option<keyed::Error<K>>) {
        self.flush();
        (self.change, self.error)
    }

    fn apply(&mut self, result: Result<Change, keyed::Error<K>>) {
        match result {
            Ok(Change::Changed) => self.change = Change::Changed,
            Ok(Change::Unchanged) => {}
            Err(error) => self.error = Some(error),
        }
    }

    pub fn poll_expiry(&mut self) -> Poll<S::Due> {
        if !S::ENABLED {
            return Poll::Idle;
        }
        self.flush();
        let result = self.state.poll_due::<true>(self.now);
        if !matches!(result, Poll::Idle) {
            self.change = Change::Changed;
        }
        result
    }

    fn flush(&mut self) {
        if let Some(staged) = self.staged.active() {
            let (_, result) = staged.flush(self.state, self.now);
            self.apply(result);
        }
    }
}

impl<'d, M, S, K> Transitions<K> for Project<'_, 'd, M, S, K>
where
    S: State<'d, K>,
    K: Copy + Eq,
{
    const ENABLED: bool = S::ENABLED;

    fn transition(&mut self, key: K, step: Transition) {
        let Some(staged) = self.staged.active() else {
            return;
        };
        let (seat, flushed) = match staged.append(key, step) {
            Fit::Kept => return,
            Fit::Retired => {
                let change = self.state.discard(key);
                return self.apply(Ok(change));
            }
            Fit::Vacant(seat) => (seat, Ok(Change::Unchanged)),
            Fit::Held => staged.flush(self.state, self.now),
        };
        let stepped = match step {
            Transition::Open => {
                seat.start(key, step);
                Ok(Change::Unchanged)
            }
            _ => self.state.transition(key, step, self.now),
        };
        self.apply(flushed);
        self.apply(stepped);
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

    fn ending(&mut self, exchange: exchange::Id<C, K>, charge: hold::Charge, linked: hold::Charge) {
        self.mode.ending(exchange, charge, linked);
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
