use super::unary;
use crate::client::receive;

#[must_use = "a request stream must be finished or explicitly cancelled"]
pub struct Stream<'scope, T = receive::UnaryKey> {
    pub(in crate::client) response: unary::Handle<'scope, T>,
}
