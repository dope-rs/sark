use crate::{http::payload::response::dispatch::chunk::Chunk, manifold::stream::Boundary};
use dope_core::driver::{
    Local,
    schedule::{app, ready},
};
use o3::depot::arena::slab;
use std::{ops::ControlFlow, task::Poll};

pub trait Install {
    type Task;
    type Key;

    fn insert(self, value: Self::Task) -> Self::Key;
}

pub trait Lookup<F, D> {
    type Key;

    fn entry(&mut self, key: &Self::Key) -> Option<slab::raw::Anchored<'_, F, D>>;
}

pub trait Invoke<'d, M> {
    type Output;

    fn invoke(
        self,
        target: ready::Target<'d>,
        work: app::Work<'_, 'd>,
        permit: app::Permit<'_, 'd>,
        driver: &mut Local<'d>,
    ) -> Poll<(Self::Output, M)>;
}

pub trait Advance<'d, M>: Sized {
    type Item;

    fn advance(
        self,
        target: ready::Target<'d>,
        work: app::Work<'_, 'd>,
        permit: app::Permit<'_, 'd>,
        driver: &mut Local<'d>,
    ) -> Poll<ControlFlow<M, (Self::Item, Self)>>;

    fn metadata_mut(&mut self) -> &mut M;
}

#[must_use]
pub enum Chunked<'d, E> {
    Held,
    Pending,
    Done,
    Item(Result<(Chunk<'d>, Boundary), E>),
}
