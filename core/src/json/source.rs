use crate::json::derive;
use o3::data::bytes::write;
use std::{convert, marker};

/// what gives a list its items, each for as long as it is written
pub(super) trait Source<M> {
    type Walk;
    type Item<'r>: crate::Encode<M>;
    type Error: Into<crate::Error>;
    /// whether `br` is told where an item's own opening begins, so that it finds the last one there
    const APART: bool;
    fn next(walk: &mut Self::Walk) -> Option<Result<Self::Item<'_>, Self::Error>>;
}

pub(super) struct Items<I>(marker::PhantomData<I>);

impl<M, I: Iterator<Item: crate::Encode<M>>> Source<M> for Items<I> {
    type Walk = I;
    type Item<'r> = I::Item;
    type Error = convert::Infallible;
    const APART: bool = false;

    #[inline(always)]
    fn next(walk: &mut I) -> Option<Result<I::Item, convert::Infallible>> {
        walk.next().map(Ok)
    }
}

pub(super) struct Lent<'a, R>(marker::PhantomData<&'a R>);

impl<'a, M, R> Source<derive::Row<M>> for Lent<'a, R>
where
    R: write::Records<Error: Into<crate::Error>> + 'a,
    for<'r> R::Row<'r>: crate::Encode<derive::Row<M>>,
{
    type Walk = R::Walk<'a>;
    type Item<'r> = R::Row<'r>;
    type Error = R::Error;
    const APART: bool = true;

    #[inline(always)]
    fn next<'r>(walk: &'r mut R::Walk<'a>) -> Option<Result<R::Row<'r>, R::Error>> {
        R::next(walk)
    }
}
