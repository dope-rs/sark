use core::convert::Infallible;
use dope_core::driver::schedule::clock;
use o3::depot::{heap::keyed, map};

use crate::manifold::{
    self,
    deadline::{
        Agenda, Lane, Phase, Scheduled,
        config::Config,
        control::{Change, Extra, State},
        timeline::{Timeline, Transition},
    },
};

pub struct Staging<K>(Option<(K, Draft)>);

pub struct Draft([Transition; 7], u8);

impl Draft {
    pub(super) fn admit<'d, K: manifold::Key, H: Extra<'d, K>>(
        self,
        key: K,
        now: clock::Moment<'d>,
        config: &Config,
        book: &mut Agenda<K, clock::Deadline<'d>, Infallible>,
        extra: &mut H,
    ) -> Result<Change, keyed::Error<K>> {
        let opening = extra.opening().filter(|(owner, _total)| *owner == key);
        let mut lane = Lane::EMPTY;
        if let Some((_, Some(at))) = opening {
            lane.phases.set(at, Phase::Total);
        }
        self.replay(&mut lane.phases, key, config, extra, now);
        let Some(next) = lane.phases.next() else {
            if opening.is_none() {
                return Ok(Change::Unchanged);
            }
            let root = book.root();
            let before = Scheduled::first(root, extra.deadline());
            *extra = H::default();
            return Ok(Change::since(before, root));
        };
        let root = book.root();
        let mut alarm = extra.deadline();
        let before = Scheduled::first(root, alarm);
        let next = Scheduled::expire(next.at, next.phase);
        let was_root = match book.heap.try_entry(key)? {
            map::Entry::Vacant(mut row) => {
                *row.resident() = lane;
                row.insert(next);
                false
            }
            map::Entry::Occupied(mut row) => {
                *row.resident() = lane;
                row.replace(next) == 0
            }
        };
        if opening.is_some() {
            *extra = H::default();
            alarm = None;
            if !was_root && before != root {
                return Ok(Change::since(before, Some(next.at)));
            }
        }
        if was_root {
            return Ok(Change::since(before, Scheduled::first(book.root(), alarm)));
        }
        Ok(match before {
            Some(at) if at <= next.at => Change::Unchanged,
            _ => Change::Changed,
        })
    }

    pub(crate) fn replay<'d, K: Copy>(
        self,
        phases: &mut Timeline<clock::Deadline<'d>>,
        key: K,
        config: &Config,
        extra: &impl Extra<'d, K>,
        now: clock::Moment<'d>,
    ) {
        let Self(steps, len) = self;
        let (pending, count) = match &steps {
            [
                Transition::Open,
                Transition::HeadAdmitted,
                Transition::InputFinished,
                rest @ ..,
            ] if len >= 3 => {
                phases.apply(config, Transition::Open, now);
                (rest.as_slice(), len - 3)
            }
            _ => (steps.as_slice(), len),
        };
        for &step in pending.iter().take(usize::from(count)) {
            phases.apply(config, extra.step(key, step), now);
        }
    }
}

pub struct Seat<'a, K>(&'a mut Staging<K>);

pub enum Fit<'a, K> {
    Kept,
    Retired,
    Vacant(Seat<'a, K>),
    Held,
}

pub trait Store<K> {
    const EMPTY: Self;

    fn active(&mut self) -> Option<&mut Staging<K>>;
}

impl<K> Store<K> for () {
    const EMPTY: Self = ();

    fn active(&mut self) -> Option<&mut Staging<K>> {
        None
    }
}

impl<K> Store<K> for Staging<K> {
    const EMPTY: Self = Self(None);

    fn active(&mut self) -> Option<&mut Staging<K>> {
        Some(self)
    }
}

impl<K: Copy + Eq> Staging<K> {
    pub(crate) fn start(&mut self, key: K, step: Transition) {
        Seat(self).start(key, step);
    }

    pub(crate) fn take(&mut self) -> Option<(K, Draft)> {
        self.0.take()
    }

    pub(crate) fn cancel(&mut self, key: K) -> Option<(K, Draft)> {
        self.0.take_if(|(held, _draft)| *held == key)
    }

    pub fn append(&mut self, key: K, step: Transition) -> Fit<'_, K> {
        match &mut self.0 {
            None => Fit::Vacant(Seat(self)),
            Some((staged, _)) if *staged != key => Fit::Held,
            Some(_) if step == Transition::Retired => {
                self.0 = None;
                Fit::Retired
            }
            Some((_, Draft(steps, len))) => {
                let count = *len;
                match steps.get_mut(usize::from(count)) {
                    Some(slot) => {
                        *slot = step;
                        *len = count + 1;
                        Fit::Kept
                    }
                    None => Fit::Held,
                }
            }
        }
    }

    pub fn flush<'d, S: State<'d, K>>(
        &mut self,
        state: &mut S,
        now: clock::Moment<'d>,
    ) -> (Seat<'_, K>, Result<Change, keyed::Error<K>>) {
        let result = if let Some((key, draft)) = self.take() {
            state.admit(key, draft, now)
        } else {
            Ok(Change::Unchanged)
        };
        (Seat(self), result)
    }
}

impl<K> Seat<'_, K> {
    pub fn start(self, key: K, step: Transition) {
        self.0.0 = Some((key, Draft([step; 7], 1)));
    }
}
