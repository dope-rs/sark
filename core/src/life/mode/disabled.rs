//! Disabled lifecycle observation.

use std::{convert::Infallible, marker::PhantomData};

use o3::buffer::hold::evidence;

use crate::{
    body::credit,
    life,
    life::{endpoint, exchange, sequence, session::report::Report},
};

#[repr(transparent)]
#[derive(Clone, Copy, Default)]
pub struct Disabled<T = ()>(pub T);

impl<C, S, P, T: Report<C, S, P>> Report<C, S, P> for Disabled<T> {
    type Sink = T::Sink;

    fn sink(&mut self) -> Option<&mut T::Sink> {
        self.0.sink()
    }
}

impl<C: Copy, S: Copy, T> life::Mode<C, S> for Disabled<T> {
    const ENABLED: bool = false;
    const STREAM_CHARGE: bool = false;
    const RESPONSE_CHARGE: bool = false;

    type Retention = evidence::Off;
    type Observer = Infallible;

    type Body<'a>
        = credit::Disabled
    where
        Self: 'a,
        C: 'a,
        S: 'a;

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

impl<E, O, T> endpoint::Mode<E, O> for Disabled<T> {
    const ENABLED: bool = false;

    type Observer = Infallible;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        None
    }
}

impl<C: Copy> sequence::Mode<C> for Disabled {
    const UNOBSERVED: Option<sequence::Unobserved<Self>> = Some(sequence::Unobserved(PhantomData));

    type Response = ();
    type Session = ();
    type TransportTag = [u8; 0];
}
