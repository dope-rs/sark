use std::{cell::Cell, ops::ControlFlow};

use o3::buffer::resident::bound;
use sark::{Guard, Head};
use sark_http::{
    field::{self, Value},
    payload::{
        fixed,
        response::{
            Static, dispatch,
            headers::{Entry, Name},
            status::Code,
        },
    },
};

use crate::common::sync;

pub struct State {
    pub replies: Cell<usize>,
    pub value: Value<Vec<u8>>,
}

pub struct Deny;

impl Guard<State> for Deny {
    type Egress<'d> = bound::AtMost<0>;

    fn check<'req, 'd, W>(
        _: Head<'req>,
        state: &'req State,
        writer: W,
    ) -> ControlFlow<W::Done, W>
    where
        'd: 'req,
        W: dispatch::Transaction<'req, 'd, Stream = dispatch::Never>,
    {
        state.replies.set(state.replies.get() + 1);
        ControlFlow::Break(<_ as dispatch::Response<'req, 'd>>::consume(
            Static::new(
                Code::UNAUTHORIZED,
                [Entry::new(
                    field::literal!(Name::try_bytes(b"x-large")),
                    state.value.borrow(),
                )],
                fixed::Body::new(b""),
            ),
            writer,
        ))
    }
}

sark::define_router! {
    pub Router: State => {
        scope "" guard (Deny,) => [
            POST "/pending" => sync::static_only,
        ],
    }
}
