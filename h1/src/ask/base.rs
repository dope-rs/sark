use crate::ask;
use o3::data::bytes::write;

/// what all requests to one peer share: the path before their own, the host and the lines behind it
#[derive(Clone, Debug)]
pub struct Base {
    pub(super) path: String,
    pub(super) lines: Vec<u8>,
}

impl Base {
    pub fn new(path: &str, host: &str, more: impl write::Phrase) -> Result<Self, ask::Wrong> {
        use sark::{head::Host, reply::Sheet, request::Target};
        let is_path = |target: Target<'_>| target.path.len() == path.len();
        if !path.is_empty() && !Target::parse(path.as_bytes()).is_some_and(is_path) {
            return Err(ask::Wrong::Path);
        }
        Host::parse(host.as_bytes()).ok_or(ask::Wrong::Host)?;
        let mut lines = Sheet::default();
        lines.run(((" HTTP/1.1\r\nHost: ", host), ("\r\n", more)));
        Ok(Self {
            path: path.strip_suffix('/').unwrap_or(path).into(),
            lines: lines.into(),
        })
    }
}
