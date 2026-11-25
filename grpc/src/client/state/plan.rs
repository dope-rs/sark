use sark_h2::client;
use crate::{client::config, protocol::{request::Scheme, section}};

#[derive(Clone, Copy)]
pub(in crate::client) struct Plan {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) limits: config::Limits,
    pub(in crate::client) carrier: client::Plan<section::Plan>,
}

impl Plan {
    pub(in crate::client) const fn new(limits: config::Limits, carrier: client::Plan<section::Plan>) -> Self {
        Self {
            scheme: Scheme::Http,
            limits,
            carrier,
        }
    }
}
