use std::marker;

use super::response;

pub type Stream<'scope> = super::request::Stream<'scope, crate::client::receive::StreamKey>;

impl<'scope> Stream<'scope> {
    pub fn split(self) -> (Send<'scope>, response::Stream<'scope>) {
        let send = Send {
            brand: self.response.brand,
            stream: self.response.stream,
        };
        (send, self.response)
    }
}

#[must_use = "a bidirectional send half must be finished or explicitly cancelled"]
pub struct Send<'scope> {
    pub(in crate::client) brand: marker::PhantomData<fn(&'scope ()) -> &'scope ()>,
    pub(in crate::client) stream: sark_h2::stream::Key,
}

