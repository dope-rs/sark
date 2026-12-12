use std::{convert::Infallible, fmt};

use crate::life::session::report::Event;

pub trait Sink<C, S, P> {
    fn report<A: fmt::Debug + ?Sized>(&mut self, event: Event<'_, C, S, P, A>);
}

impl<C, S, P> Sink<C, S, P> for Infallible {
    fn report<A: fmt::Debug + ?Sized>(&mut self, _: Event<'_, C, S, P, A>) {
        match *self {}
    }
}
