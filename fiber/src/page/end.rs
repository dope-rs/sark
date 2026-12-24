use crate::page;
use dope_fiber::place;
use sark::reply;

pub(super) struct End<E>(pub(super) E);

impl<R: page::Route, E: page::Ends> place::Show<R> for End<E> {
    type Out = reply::Sent;

    #[inline(always)]
    fn show<'l>(self, value: R::Output<'l>, turn: &mut dope_fiber::Turn<'_>) -> reply::Sent
    where
        R: 'l,
    {
        self.0.end::<R>(value, turn)
    }
}
