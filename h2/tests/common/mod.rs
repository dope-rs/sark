use o3::buffer::{Residency, hold};
use o3::depot::arena::slab;
use sark_h2::stream;
use std::cell::Cell;

type Key = slab::raw::Packed<stream::Id, stream::Issuer>;

pub const INITIAL_SETTINGS: &[u8; 9] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];

pub struct Counted<'a, 'b> {
    pub bytes: &'a [u8],
    pub reads: &'b Cell<usize>,
}

impl AsRef<[u8]> for Counted<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        self.bytes
    }
}

impl Residency for Counted<'_, '_> {
    fn resident(&self) -> usize {
        self.reads.set(self.reads.get().wrapping_add(1));
        0
    }
}

impl hold::raw::Slice for Counted<'_, '_> {}

pub mod body;
pub mod capacity;
pub mod headers;
pub mod hpack;
pub mod protocol;
pub mod recipe;
pub mod retain;
pub mod session;
