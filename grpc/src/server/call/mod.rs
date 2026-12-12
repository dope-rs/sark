pub mod raw;

use crate::{Code, message, protocol::request};

pub enum Response<M, P> {
    Unary(M),
    Stream(P),
}

pub trait Service: Sized {
    type Message: prost::Message;
    type Stream: Iterator<Item: prost::Message>;

    fn route(head: request::Head) -> Result<Self, Code>;
    fn respond(
        &self,
        request: message::Frame<'_>,
    ) -> Result<Response<Self::Message, Self::Stream>, Code>;
}
