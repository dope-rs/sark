use core::borrow::Borrow;

use o3::buffer::{self, storage};
use sark_core::route;
use sark_http::{h1::head::line, request};

use crate::{
    Cursor, View,
    wire::{self, recv},
};

pub trait Seal<'input, 'cursor: 'input, 'fresh: 'input, const FRESH: bool, Q, H, Line> {
    type Wire: buffer::raw::Source;
    type Head: Borrow<line::Parts>;
    type Source;
    type Backing<'loan>: request::Source;

    fn head(&self) -> &Self::Head;
    fn input(&self) -> View<'_>;
    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, Self::Source);
}

impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line>
    Seal<'input, 'cursor, 'fresh, true, Q, H, Line>
    for line::Request<&'input mut Cursor<'cursor, 'fresh>>
where
    Q: route::Schema,
    H: wire::raw::Storage<Q, Line>,
{
    type Wire = &'input mut Cursor<'cursor, 'fresh>;
    type Head = Self;
    type Source = ();
    type Backing<'loan> = &'loan [u8];

    fn head(&self) -> &Self {
        self
    }

    fn input(&self) -> View<'_> {
        self.owner().view()
    }

    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, ()) {
        (self.into_source(), ())
    }
}

impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line, S>
    Seal<'input, 'cursor, 'fresh, false, Q, H, Line> for (S, &'input mut Cursor<'cursor, 'fresh>)
where
    Q: route::Schema,
    H: wire::raw::Storage<Q, Line, Source = S>,
    S: Borrow<line::Parts>,
{
    type Wire = recv::Buffer;
    type Head = S;
    type Source = S;
    type Backing<'loan> = storage::Shared;

    fn head(&self) -> &S {
        &self.0
    }

    fn input(&self) -> View<'_> {
        self.1.view()
    }

    fn into_parts(self) -> (&'input mut Cursor<'cursor, 'fresh>, S) {
        (self.1, self.0)
    }
}
