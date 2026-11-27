use dope::manifold::network::listener::conn::write;
use dope::manifold::network::listener::conn::write::error;
use o3::buffer::{resident, write::consume};
use sark_core::manifold::client::io;
use sark_http::field::metadata::section::rules;

use crate::{
    ServerRole,
    conn::{event, machine},
};

pub(in crate::server) mod flush;

/// Exact output failure after rejected payload owners and receipts are released.
#[derive(Debug)]
pub enum Failure {
    Capacity(write::Reject),
    Input(io::Error),
    Prefix(consume::Error),
    Mismatch(error::Cause),
}

pub(in crate::server) trait State<'d> {
    type Fields: rules::Policy;
    type Evidence: event::Evidence;

    fn protocol(
        &mut self,
    ) -> &mut machine::Connection<
        'd, ServerRole,
        Self::Fields,
        resident::Shared<'d>,
        rules::RejectPush,
        Self::Evidence,
    >;

    fn settle(&mut self) -> flush::End;
}
