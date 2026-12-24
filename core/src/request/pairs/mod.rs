use crate::{head, request};
use std::marker;

pub(super) mod bits;
pub(super) mod entries;
pub(super) mod formed;
pub(super) mod keys;
pub(super) mod source;

/// a kind made of the pairs of a query or of a form
pub trait Pairs<'a>: Sized {
    const NAMES: head::List;
    const NUMBERS: bool;

    type Slots: Default;

    /// asks for each of its names once, in its order, and takes the pairs that stand so
    fn pairs<S: request::Source<'a>>(slots: &mut Self::Slots, source: &mut S);

    /// takes the value of the name at this place, of a name that comes twice the first
    fn answer<S: request::Source<'a>>(slots: &mut Self::Slots, at: usize, source: &mut S);

    /// has each name its value
    fn is_full(slots: &Self::Slots) -> bool;

    fn take(slots: Self::Slots) -> Result<Self, request::Wrong>;

    /// out of a body that is spelled like a query
    #[inline(always)]
    fn body(text: &'a [u8]) -> Result<Self, request::Wrong> {
        use crate::request::Entries;
        Self::take(Entries::new(text).fill::<Spelled<Self>>())
    }
}

struct Spelled<T>(marker::PhantomData<T>);

impl<'a, T: Pairs<'a>> head::Fields<'a> for Spelled<T> {
    const QUERY: head::List = T::NAMES;

    type Slots = T::Slots;
    type Held = head::Reads;

    #[inline(always)]
    fn pairs<S: request::Source<'a>>(slots: &mut T::Slots, source: &mut S) {
        T::pairs(slots, source);
    }

    #[inline(always)]
    fn answer<S: request::Source<'a>>(slots: &mut T::Slots, at: usize, source: &mut S) {
        T::answer(slots, at, source);
    }

    #[inline(always)]
    fn is_full(slots: &T::Slots) -> bool {
        T::is_full(slots)
    }
}
