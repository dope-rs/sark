use sark_http::{
    h1::head::{Limit, response},
    payload::response::Method,
};

use crate::{
    client::headers,
    upgrade::{self, response::Admission},
};

pub(super) struct Opening {
    pub(super) head: response::raw::State,
    pub(super) fields: Result<Admission, upgrade::Error>,
    pub(super) offset: usize,
}

impl Opening {
    pub(super) fn new(offset: usize) -> Self {
        Self {
            head: response::raw::State::new(
                Method::Other,
                Limit::RESPONSE.with_bytes(headers::MAX_BYTES - offset),
            ),
            fields: Ok(Admission::default()),
            offset,
        }
    }
}
