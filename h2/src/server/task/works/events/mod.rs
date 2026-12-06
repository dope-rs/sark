use crate::{
    conn::event,
    server::task::{self, Connection},
    stream::Key,
};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::{rules, state::decode::Head};
use std::convert::Infallible;

pub mod raw;

/// Exclusive connection and request store while dispatching one admitted HEAD.
pub struct Opening<
    'a,
    'meta,
    'work,
    'd,
    I,
    F: rules::Policy,
    E: event::Evidence,
    O,
    M,
    P,
    const N: usize = 9,
> {
    pub book: &'a mut task::raw::Requests<I, N>,
    pub native: &'a mut Connection<'d, F, E>,
    pub turn: &'a mut task::raw::Turn<'meta, 'work, 'd, O, M, P>,
    key: Key,
    boundary: Boundary,
}

impl<'a, 'meta, 'work, 'd, I, F: rules::Policy, E: event::Evidence, O, M, P, const N: usize>
    Opening<'a, 'meta, 'work, 'd, I, F, E, O, M, P, N>
{
    pub(in crate::server) fn new(
        book: &'a mut task::raw::Requests<I, N>,
        native: &'a mut Connection<'d, F, E>,
        turn: &'a mut task::raw::Turn<'meta, 'work, 'd, O, M, P>,
        key: Key,
        boundary: Boundary,
    ) -> Self {
        Self {
            book,
            native,
            turn,
            key,
            boundary,
        }
    }

    pub fn key(&self) -> Key {
        self.key
    }

    pub fn boundary(&self) -> Boundary {
        self.boundary
    }
}

pub trait Stream<'d, F: rules::Policy>: Sized {
    fn data(
        self,
        conn: &mut Connection<'d, F>,
        data: event::raw::DataPayload<'d>,
        boundary: Boundary,
    );
    fn trailers(self, conn: &mut Connection<'d, F>, head: Head<F, ()>, boundary: Boundary);
    fn reset(self, conn: &mut Connection<'d, F>);
}

impl<'d, F: rules::Policy> Stream<'d, F> for Infallible {
    fn data(self, _: &mut Connection<'d, F>, _: event::raw::DataPayload<'d>, _: Boundary) {
        match self {}
    }
    fn trailers(self, _: &mut Connection<'d, F>, _: Head<F, ()>, _: Boundary) {
        match self {}
    }
    fn reset(self, _: &mut Connection<'d, F>) {
        match self {}
    }
}
