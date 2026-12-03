use std::mem;

use sark_core::duplex::{self, input, machine};

use crate::manifold::server;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::manifold) enum Response {
    #[default]
    Pending,
    Sent,
}

pub(in crate::manifold) struct State<'d, D: duplex::Session<'d>> {
    pub(in crate::manifold) input: input::State<'d, D, server::raw::Buf<'d>>,
    pub(in crate::manifold) response: Response,
}

const _: () = {
    assert!(
        mem::size_of::<input::State<'static, duplex::Never, server::raw::Buf<'static>>>()
            <= mem::size_of::<server::raw::Buf<'static>>()
                + mem::size_of::<machine::Machine<'static, duplex::Never>>()
                + 16
    );
};
