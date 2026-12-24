use dope::queue;
use sark::reply;

/// where the answer of a page is written
pub trait Outs: Sized {
    const WIRE: bool;

    type Carrier<'t>: reply::Carrier
    where
        Self: 't;

    fn out<'t>(self, turn: &'t mut dope_fiber::Turn<'_>) -> reply::Out<'t, Self::Carrier<'t>>
    where
        Self: 't;
}

/// for a page that needs no wire itself, called or behind a wait
impl<'a, C: reply::Carrier> Outs for reply::Out<'a, C> {
    const WIRE: bool = false;

    type Carrier<'t>
        = C
    where
        Self: 't;

    #[inline(always)]
    fn out<'t>(self, _: &'t mut dope_fiber::Turn<'_>) -> reply::Out<'t, C>
    where
        Self: 't,
    {
        self
    }
}

/// in the room of the page's own wire
pub(crate) struct Wire<'a, P>(pub(crate) reply::Pen<'a, P>);

impl<P: reply::Plan> Outs for Wire<'_, P> {
    const WIRE: bool = true;

    type Carrier<'t>
        = reply::Way<'t, P, queue::Space<'t>>
    where
        Self: 't;

    #[inline(always)]
    fn out<'t>(self, turn: &'t mut dope_fiber::Turn<'_>) -> reply::Out<'t, Self::Carrier<'t>>
    where
        Self: 't,
    {
        reply::Out::new(self.0, turn.io.space.lend())
    }
}
