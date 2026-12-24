use crate::reply;

/// who takes an answer to its wire
pub trait Carrier: Sized {
    const WIRE: reply::Wire = <Self::Plan as reply::Plan>::WIRE;

    type Plan: reply::Plan;
    type Room;

    /// how it is spelled and where it goes, each once
    fn part(self) -> (Self::Plan, Self::Room);

    /// a sheet in that room for at most `most` bytes, `usize::MAX` if nobody knows
    fn open<'r>(room: Self::Room, most: usize) -> reply::Sheet<'r>
    where
        Self: 'r;
}
