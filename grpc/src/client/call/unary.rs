use std::marker;

use crate::client::receive;

#[must_use = "a call must be completed or explicitly cancelled"]
pub struct Handle<'scope, T = receive::UnaryKey> {
    pub(in crate::client) brand: marker::PhantomData<fn(&'scope ()) -> &'scope ()>,
    pub(in crate::client) stream: sark_h2::stream::Key,
    pub(in crate::client) completion: T,
}
