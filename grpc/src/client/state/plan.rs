use sark_h2::conn::config::Validated;
use sark_http::field::metadata::block::Response;

use crate::{client::config, protocol::request::Scheme};

#[derive(Clone, Copy)]
pub(in crate::client) struct Plan {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) limits: config::Limits,
    pub(in crate::client) carrier: Validated<Response>,
}

impl Plan {
    pub(in crate::client) const fn new(
        limits: config::Limits,
        carrier: Validated<Response>,
    ) -> Self {
        Self {
            scheme: Scheme::Http,
            limits,
            carrier,
        }
    }
}
