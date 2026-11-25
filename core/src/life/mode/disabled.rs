//! Disabled lifecycle observation.

use std::convert::Infallible;

use o3::buffer::hold::evidence;

use crate::{
    body::credit,
    life,
    life::{endpoint, exchange, sequence},
};

#[derive(Clone, Copy, Default)]
pub struct Disabled;

impl<C: Copy, S: Copy> life::Mode<C, S> for Disabled {
    const ENABLED: bool = false;
    const STREAM_CHARGE: bool = false;

    type Retention = evidence::Off;
    type Observer = Infallible;

    type Body<'a>
        = credit::Disabled
    where
        Self: 'a,
        C: 'a,
        S: 'a;

    fn response_committed(
        &mut self,
        _: exchange::Id<C, S>,
        _: usize,
        _: evidence::Off,
        _: evidence::Off,
    ) {}

    fn retained(
        &mut self,
        _: exchange::Id<C, S>,
        _: evidence::Off,
        _: sark_http::owner::Change,
    ) {}

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        None
    }

    fn body<'a>(&'a mut self, _: exchange::Id<C, S>) -> Self::Body<'a>
    where
        C: 'a,
        S: 'a,
    {
        credit::Disabled::new()
    }
}

impl<E, O> endpoint::Mode<E, O> for Disabled {
    const ENABLED: bool = false;

    type Observer = Infallible;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        None
    }
}

impl<C: Copy> sequence::Mode<C> for Disabled {
    const UNOBSERVED: Option<sequence::Unobserved<Self>> =
        Some(sequence::Unobserved(core::marker::PhantomData));

    type Response = ();
    type Session = ();
    type TransportTag = ();
}
