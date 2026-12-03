use sark_h2::{ClientRole, conn::config::Validated};

use crate::{client::config, protocol::request::Scheme};

#[derive(Clone, Copy)]
pub(in crate::client) struct Plan {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) limits: config::Limits,
    pub(in crate::client) carrier: Validated<ClientRole>,
}

impl Plan {
    pub(in crate::client) const fn new(
        limits: config::Limits,
        carrier: Validated<ClientRole>,
    ) -> Self {
        Self {
            scheme: Scheme::Http,
            limits,
            carrier,
        }
    }
}
