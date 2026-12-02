use o3::buffer::storage::Shared;
use dope::manifold::network::listener::conn::write;
use dope::manifold::network::listener::conn::write::error;
use o3::buffer::{resident, write::consume};
use sark_core::manifold::client::io;
use sark_http::field::metadata::section::rules;

use crate::{
    ServerRole,
    conn::{event, machine},
};

#[derive(Clone, Copy)]
pub(crate) enum Progress {
    Blocked,
    Committed,
}

pub(crate) enum End {
    Close,
    Keep,
}

/// Exact output failure after rejected payload owners and receipts are released.
#[derive(Debug)]
pub enum Failure {
    Capacity(write::Reject),
    Input(io::Error),
    Prefix(consume::Error),
    Mismatch(error::Cause),
}

pub(crate) trait State<'d> {
    type Fields: rules::Policy;
    type Evidence: event::Evidence;

    fn protocol(
        &mut self,
    ) -> &mut machine::Connection<
        'd,
        ServerRole,
        Self::Fields,
        Shared<resident::State<'d>>,
        rules::RejectPush,
        Self::Evidence,
    >;

    fn settle(&mut self) -> End;
}
