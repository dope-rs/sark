use crate::server::{Bank, bank::node::Node};
use std::{mem, ptr};

#[must_use = "dropping the lease returns its reservation"]
pub(in crate::server) struct Lease<'a, G> {
    pub(in crate::server) owner: &'a Bank<G>,
    pub(in crate::server) node: &'a Node,
}

impl<G> Drop for Lease<'_, G> {
    fn drop(&mut self) {
        self.node.next.set(self.owner.free.get());
        self.owner.free.set(Some(ptr::NonNull::from(self.node)));
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<'static, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Lease<'static, ()>>>() == mem::size_of::<Lease<'static, ()>>());
};
