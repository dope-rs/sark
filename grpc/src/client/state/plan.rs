use o3::depot::map;
use sark_h2::conn::config::Validated;
use sark_http::field::metadata::block::Response;

use crate::{client::config, protocol::request::Scheme};

#[derive(Clone, Copy)]
pub(in crate::client) struct Plan {
    pub(in crate::client) scheme: Scheme,
    pub(in crate::client) limits: config::Limits,
    pub(in crate::client) calls: map::Plan,
    pub(in crate::client) carrier: Validated<Response>,
}
