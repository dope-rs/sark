use crate::{
    host,
    run::{self, every, work},
};
use dope_fiber::resource;
use std::fmt;

pub trait Opens<'d, const N: usize>: run::Server<Pools = Self::List> + every::Every<'d> {
    type List: resource::Mount<'d, work::Behind<'d, Self, N>, host::Base<'d, Self>>
        + resource::Resource<Error: fmt::Display>;
}

impl<'d, S, const N: usize> Opens<'d, N> for S
where
    S: every::Every<'d>,
    S::Pools: resource::Mount<'d, work::Behind<'d, S, N>, host::Base<'d, S>>,
{
    type List = S::Pools;
}
