use crate::head;
use std::marker;

/// the head is read when the body has come: its lines are wanted now, its slots then
pub struct Later<T>(marker::PhantomData<T>);

impl<'a, T: head::Fields<'a>> head::Fields<'a> for Later<T> {
    const LINES: bool = T::LINES || T::NAMES.len() + T::COOKIES.len() != 0;

    type Slots = ();
    type Held = head::Reads;
}
