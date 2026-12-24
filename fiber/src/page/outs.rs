use dope_manifold::io;
use sark::reply;
use std::marker;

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

/// where the page is called, its answer goes out at once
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

/// behind a page that waited
pub(crate) struct Later<'a, 'd, 'p, P, I> {
    pen: reply::Pen<'p, P>,
    io: &'a mut I,
    life: marker::PhantomData<&'d ()>,
}

impl<'a, 'p, P, I> Later<'a, '_, 'p, P, I> {
    #[inline(always)]
    pub(crate) const fn new(pen: reply::Pen<'p, P>, io: &'a mut I) -> Self {
        Self {
            pen,
            io,
            life: marker::PhantomData,
        }
    }
}

impl<'d, P: reply::Plan, I: io::Io<'d, Peer = ()>> Outs for Later<'_, 'd, '_, P, I> {
    const WIRE: bool = false;

    type Carrier<'t>
        = reply::Way<'t, P, I::Room<'t>>
    where
        Self: 't;

    #[inline(always)]
    fn out<'t>(self, _: &'t mut dope_fiber::Turn<'_>) -> reply::Out<'t, Self::Carrier<'t>>
    where
        Self: 't,
    {
        reply::Out::new(self.pen, self.io.parts(()).1)
    }
}

/// in the room of the page's own wire
pub(crate) struct Wire<'a, P>(pub(crate) reply::Pen<'a, P>);

impl<P: reply::Plan> Outs for Wire<'_, P> {
    const WIRE: bool = true;

    type Carrier<'t>
        = reply::Way<'t, P, reply::Sheet<'t>>
    where
        Self: 't;

    #[inline(always)]
    fn out<'t>(self, turn: &'t mut dope_fiber::Turn<'_>) -> reply::Out<'t, Self::Carrier<'t>>
    where
        Self: 't,
    {
        reply::Out::new(self.0, reply::Sheet::from(&mut turn.io.space))
    }
}
