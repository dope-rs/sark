pub(super) mod bank;

use crate::server::{Marked, SETS, config, runtime::state};
use bank::Bank;
use o3::depot::{map, queue::indexed::lanes::Issuer};
use std::{cell, mem};

struct Node {
    value: Marked,
    index: u32,
    next: cell::Cell<u32>,
}

#[must_use = "dropping the lease returns its reservation"]
pub(in crate::server) struct Lease<'a, G> {
    owner: &'a Bank<G>,
    node: &'a Node,
}

impl<'a, G> Lease<'a, G> {
    pub(in crate::server) fn take(
        bank: &'a Bank<G>,
        streams: map::Plan,
    ) -> Result<(Self, Issuer<'a, config::Call, SETS>), state::Error> {
        let node = bank
            .block
            .get(bank.free.get() as usize)
            .ok_or(state::Error::Connections {
                capacity: *bank.block.extent(),
            })?;
        let issuer =
            Issuer::try_new(streams, &node.value).map_err(|error| state::Error::Extent {
                requested: error.index,
                capacity: error.capacity,
            })?;
        bank.free.set(node.next.get());
        Ok((Self { owner: bank, node }, issuer))
    }

    pub(in crate::server) fn parts(&self) -> (&'a Marked, &'a config::Limits) {
        (&self.node.value, &self.owner.limits)
    }
}

impl<G> Drop for Lease<'_, G> {
    fn drop(&mut self) {
        self.node.next.set(self.owner.free.replace(self.node.index));
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<'static, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Lease<'static, ()>>>() == mem::size_of::<Lease<'static, ()>>());
};
