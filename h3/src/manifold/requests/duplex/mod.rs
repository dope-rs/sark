use sark_core::duplex;

pub(super) mod input;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::manifold) enum Response {
    #[default]
    Pending,
    Sent,
}

pub(in crate::manifold) struct State<'d, D: duplex::Session<'d>> {
    pub(super) input: input::Input<'d, D>,
    pub(super) response: Response,
}
