use o3::alloc;
use o3::depot::{
    arena::slab::key::{Generation, Handle, Parts},
    map::{self, keyed::exact::phase},
    queue::indexed::lanes::entry,
};
use sark_core::manifold::schedule::{self, Activation, LANES, Limit, Runtime, drive::Advance};
use turns::Blocked;

pub mod drive;
pub mod remove;
pub mod turns;

type Key = Handle<Rows>;
type Slot<'a, T> = entry::raw::Slot<'a, Key, T, LANES, phase::Occupied>;
type Step<'a> = Advance<'a, Key, Blocked>;

pub const TURN: schedule::Report = schedule::Report {
    turns: 1,
    completed: 0,
};

#[derive(Debug)]
pub enum Rows {}

impl Rows {
    pub fn key(index: u32) -> Key {
        Key::from_parts(Parts::new(index, Generation::MIN))
    }

    pub fn try_runtime<T, const N: usize>() -> Result<Runtime<Key, T, Blocked>, alloc::Error> {
        Runtime::try_bounded(map::Plan::fixed::<N>(), ())
    }

    pub fn try_insert<T, L: Limit>(
        run: &mut Runtime<Key, T, Blocked, LANES, L>,
        key: Key,
        value: T,
        next: Activation<Blocked>,
    ) -> Result<(), (L::Refusal<Key>, T)> {
        match run.try_vacant(key) {
            Ok(vacant) => vacant.insert(value),
            Err(error) => return Err((error, value)),
        };
        let Some(mut row) = run.entry(key) else {
            unreachable!("inserted")
        };
        row.activate(next);
        Ok(())
    }
}

pub trait Drive<T> {
    type Permit;

    fn permit(&mut self) -> Option<Self::Permit>;
    fn turn(&mut self, permit: Self::Permit, slot: Slot<'_, T>, advance: Step<'_>);

    fn drive(&mut self, run: &mut Runtime<Key, T, Blocked>) -> schedule::Report {
        let mut round = run.round::<false>();
        while let Some((entry, advance)) = round.next_entry() {
            let Some(permit) = self.permit() else {
                break;
            };
            self.turn(permit, entry, advance);
        }
        round.finish().1
    }
}
