use std::{cell::Cell, marker::PhantomData};

use sark_core::manifold::duplex;

use crate::common::h1::{Connect, Session};

pub enum Kind {
    Single,
    Multiple,
    Conditional,
}

pub struct State<'a, 'd, C> {
    pub bytes: &'a [u8],
    pub source: C,
    pub driver: PhantomData<&'d ()>,
}

pub trait Source {
    type Session<'a>: for<'d> duplex::Session<'d>
    where
        Self: 'a;

    fn session<'a>(&'a self, bytes: &'a [u8]) -> Self::Session<'a>;
}

impl Source for Cell<usize> {
    type Session<'a> = Session<'a, (), 1>;

    fn session<'a>(&'a self, bytes: &'a [u8]) -> Self::Session<'a> {
        Session([(self, bytes)], PhantomData)
    }
}

#[sark_fiber::duplex]
pub(crate) fn open<'env, 'a, 'driver, C>(
    _: Connect,
    state: &'env State<'a, 'driver, C>,
) -> C::Session<'env>
where
    C: Source,
{
    state.source.session(state.bytes)
}

sark_fiber::define_route! {
    pub(crate) App<'brand, __ID>: State<'brand, '_, __ID> => {
        CONNECT "*" => open,
    }
}
