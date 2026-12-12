pub(super) mod bank;

use crate::server::{Marked, config, runtime::state};
use bank::Bank;
use sark_h2::server::app;
use std::{cell, mem, ptr};

struct Node {
    value: Marked,
    next: cell::Cell<Option<ptr::NonNull<Node>>>,
}

#[must_use = "dropping the lease returns its reservation"]
pub(in crate::server) struct Lease<'a, G> {
    owner: &'a Bank<G>,
    node: &'a Node,
}

impl<'a, G> Lease<'a, G> {
    pub(in crate::server) fn take(
        bank: &'a Bank<G>,
        capacity: app::Capacity,
    ) -> Result<Self, state::Error> {
        let first = bank.free.get().ok_or(state::Error::Connections {
            capacity: *bank.block.extent(),
        })?;
        // SAFETY: every free-list node lives in the bank's fixed block for this borrow.
        let node = unsafe { first.as_ref() };
        let extent = node.value.capacity();
        let asked = capacity.streams().capacity();
        if extent != asked.get() {
            return Err(state::Error::Extent {
                requested: asked,
                capacity: extent,
            });
        }
        bank.free.set(node.next.get());
        Ok(Self { owner: bank, node })
    }

    pub(in crate::server) fn parts(&self) -> (&'a Marked, &'a config::Limits) {
        (&self.node.value, &self.owner.limits)
    }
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
