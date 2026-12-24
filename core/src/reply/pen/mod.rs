use crate::{head, press, reply};
use dope_manifold::io;
use std::cell;

pub(super) mod along;
pub(super) mod carrier;
pub(super) mod ink;
pub(super) mod note;
pub(super) mod offer;
pub(super) mod room;
pub(super) mod way;

/// what an answer is written with, `carrier` is a bare plan until a room joins it
pub struct Pen<'a, C> {
    pub terms: Option<head::Terms<'a>>,
    pub press: Option<&'a mut press::Press>,
    pub carrier: C,
    pub offer: reply::Offer,
    /// who is answered, and what may be lent to him
    pub seen: &'a io::Seen<'a, 'a>,
}

impl<'a, C> Pen<'a, C> {
    pub(super) fn to<'r, R>(self, room: R) -> Pen<'a, reply::Way<'r, C, R>> {
        Pen {
            terms: self.terms,
            press: self.press,
            carrier: reply::Way::new(self.carrier, room),
            offer: self.offer,
            seen: self.seen,
        }
    }

    #[inline(always)]
    pub fn along<L>(
        self,
        lines: L,
        note: &'a cell::Cell<Option<reply::Note>>,
    ) -> Pen<'a, reply::Along<'a, C, L>> {
        Pen {
            terms: self.terms,
            press: self.press,
            carrier: reply::Along {
                carrier: self.carrier,
                lines,
                note,
            },
            offer: self.offer,
            seen: self.seen,
        }
    }
}

impl<'a, C: reply::Carrier> Pen<'a, C> {
    /// the pen keeps the plan, the room stands beside it
    #[inline(always)]
    pub(super) fn part(self) -> (Pen<'a, C::Plan>, C::Room) {
        let (plan, room) = self.carrier.part();
        let pen = Pen {
            terms: self.terms,
            press: self.press,
            carrier: plan,
            offer: self.offer,
            seen: self.seen,
        };
        (pen, room)
    }
}
