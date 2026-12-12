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

impl<K: Copy + Eq> Staging<K> {
    pub const EMPTY: Self = Self(None);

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
            for &step in steps.iter().take(usize::from(len)) {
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
