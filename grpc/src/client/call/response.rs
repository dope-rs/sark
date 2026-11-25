use crate::client::receive;

pub type Stream<'scope> = super::unary::Handle<'scope, receive::StreamKey>;
