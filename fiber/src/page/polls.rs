use crate::page;
use dope_fiber::place;
use sark::reply;
use std::{pin, task};

/// a page in its place
pub trait Polls {
    fn poll<E: page::Ends>(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        ends: E,
    ) -> task::Poll<reply::Sent>;
}

impl<'d, R: page::Route + 'd, const N: usize> Polls for place::Cell<'d, R, N> {
    #[inline(always)]
    fn poll<E: page::Ends>(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        ends: E,
    ) -> task::Poll<reply::Sent> {
        use crate::page::end::End;
        place::Cell::poll(self, turn, End(ends))
    }
}
