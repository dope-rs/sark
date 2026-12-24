use crate::reply;
use std::marker;

/// a plan, and a room that nobody has opened yet
pub struct Way<'r, P, R> {
    plan: P,
    room: R,
    life: marker::PhantomData<&'r ()>,
}

impl<P, R> Way<'_, P, R> {
    pub(super) const fn new(plan: P, room: R) -> Self {
        Self {
            plan,
            room,
            life: marker::PhantomData,
        }
    }
}

impl<'r, P: reply::Plan, R: reply::Room<'r>> reply::Carrier for Way<'r, P, R> {
    type Plan = P;
    type Room = R;

    #[inline(always)]
    fn part(self) -> (P, R) {
        (self.plan, self.room)
    }

    #[inline(always)]
    fn open<'x>(room: R, most: usize) -> reply::Sheet<'x>
    where
        Self: 'x,
    {
        room.open(most)
    }
}
