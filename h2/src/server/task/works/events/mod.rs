use crate::{conn::event, server::task::Connection};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::section::{rules, state::decode::Head};
use std::convert::Infallible;

pub mod raw;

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
