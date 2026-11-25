use o3::buffer::resident;
use sark_core::{body::credit, decode::request, duplex, manifold::schedule};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, machine},
    server::task::response,
    stream,
};

pub(in crate::server::task) struct Slot<'a, 'd, P: request::Prepared<'d>, F: rules::Policy, D: duplex::Session<'d>, X> {
    pub(in crate::server::task) connection:
        &'a mut machine::Connection<crate::ServerRole, F, resident::Shared<'d>>,
    pub(in crate::server::task) response: schedule::Vacant<'a, stream::Key, response::Response<'d, P, D, X>, conn::DataBlock>,
    pub(in crate::server::task) body_credit: &'a mut credit::raw::Account,
}
