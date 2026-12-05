use std::ptr::NonNull;

use o3::depot::heap;

use crate::{
    deadline::{self, sealed::Block},
    manifold,
};

pub(in crate::deadline) struct Row<'a, K: manifold::raw::Key, V, R, X, I> {
    pub(super) block: &'a mut Block<K, V, R, X>,
    pub(super) key: K,
    pub(super) index: I,
}

impl<K: manifold::raw::Key, V, R, I> Row<'_, K, V, R, NonNull<R>, I> {
    pub(in crate::deadline) fn resident(&mut self) -> &mut R {
        // SAFETY: entry admitted this key or due selected it from the same tree.
        // repeat initialized the entire auxiliary plane before publishing the tree.
        unsafe { self.block.resident_mut(self.key) }
    }
}

impl<K: manifold::raw::Key, V: Ord, R, X> Row<'_, K, V, R, X, ()> {
    pub(in crate::deadline) fn insert(self, value: V) {
        // SAFETY: this absent physical index guarantees a spare dense position.
        unsafe { heap::raw::Source::append(self.block, (self.key, value)) };
    }
}

impl<K: manifold::raw::Key, V: Copy + Ord, R, X> Row<'_, K, V, R, X, usize> {
    pub(in crate::deadline) fn key(&self) -> K {
        self.key
    }

    pub(in crate::deadline) fn value(&self) -> V {
        // SAFETY: the exclusive live row retains this initialized position.
        unsafe { self.block.heap_value(self.index) }.1
    }

    pub(in crate::deadline) fn commit<const UPDATE: bool>(
        self,
        value: Option<V>,
    ) -> deadline::Mutation {
        // SAFETY: this sole row admits the same key for replacement or one removal.
        unsafe {
            match value {
                Some(value) => {
                    heap::raw::Source::replace::<UPDATE>(self.block, self.index, (self.key, value));
                }
                None => {
                    heap::raw::Source::remove(self.block, self.index);
                }
            }
        }
        deadline::Mutation::at(self.index)
    }
}
