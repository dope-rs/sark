use sark_h2::stream::Id;

use crate::{metadata, protocol::request, server::service::messages};

pub struct Request<'a, 'd> {
    pub stream_id: Id,
    pub head: request::Head,
    pub messages: messages::Messages<'a, 'd>,
    pub trailers: metadata::Decoded,
}
