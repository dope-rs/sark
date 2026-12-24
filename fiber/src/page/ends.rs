use crate::page::{self, outs};
use sark::reply;

/// what becomes of the value of a page
pub trait Ends: Sized {
    const WIRE: bool;

    fn end<'l, R>(self, value: R::Output<'l>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent
    where
        R: page::Route + 'l;

    fn say<M>(self, value: impl sark::Response<M>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent;

    fn over(self, sent: reply::Sent) -> reply::Sent;
}

impl<O: outs::Outs> Ends for O {
    const WIRE: bool = O::WIRE;

    #[inline(always)]
    fn end<'l, R>(self, value: R::Output<'l>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent
    where
        R: page::Route + 'l,
    {
        R::send(value, self.out(turn))
    }

    fn say<M>(self, value: impl sark::Response<M>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent {
        value.send(self.out(turn))
    }

    fn over(self, sent: reply::Sent) -> reply::Sent {
        sent
    }
}
