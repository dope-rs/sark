use o3::buffer::storage::Shared;

use crate::{json::segment::frames::Captured, request};

/// Contexts that preserve the exact bytes admitted by the selected grammar.
pub trait Context: Copy {
    type Owner;
    fn bind<F>(self, bytes: Captured<F>) -> Self::Owner;
}

impl Context for () {
    type Owner = Shared;
    fn bind<F>(self, bytes: Captured<F>) -> Shared {
        bytes.0
    }
}

impl<'d> Context for request::Id<'d> {
    type Owner = request::Bytes<'d>;
    fn bind<F>(self, bytes: Captured<F>) -> Self::Owner {
        request::Bytes::from_shared(self, bytes.0)
    }
}
