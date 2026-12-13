use dope_core::driver::schedule::clock;
use o3::depot::heap::keyed;

use crate::deadline::{
    control::{Change, Draft, State},
    timeline::Transition,
};

pub struct Staging<K>(Option<(K, [Transition; 7], u8)>);

pub struct Seat<'a, K>(&'a mut Staging<K>);

pub enum Fit<'a, K> {
    Kept,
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
    pub fn append(&mut self, key: K, step: Transition) -> Fit<'_, K> {
        match &mut self.0 {
            None => Fit::Vacant(Seat(self)),
            Some((staged, _, _)) if *staged != key => Fit::Held,
            Some(_) if step == Transition::Retired => {
                self.0 = None;
                Fit::Kept
            }
            Some((_, steps, len)) => {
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
        let result = if let Some((key, steps, len)) = self.0.take()
            && let Some(config) = state.config()
        {
            let mut draft = Draft::EMPTY;
            let (pending, count) = match &steps {
                [
                    Transition::Open,
                    Transition::HeadAdmitted,
                    Transition::InputFinished,
                    rest @ ..,
                ] if len >= 3 => {
                    draft.step(config, Transition::Open, now);
                    (rest.as_slice(), len - 3)
                }
                _ => (steps.as_slice(), len),
            };
            for &step in pending.iter().take(usize::from(count)) {
                draft.step(config, step, now);
            }
            state.admit(key, draft)
        } else {
            Ok(Change::Unchanged)
        };
        (Seat(self), result)
    }
}

impl<K> Seat<'_, K> {
    pub fn start(self, key: K, step: Transition) {
        self.0.0 = Some((key, [step; 7], 1));
    }
}
