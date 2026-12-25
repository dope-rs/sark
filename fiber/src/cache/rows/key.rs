use crate::cache;
use o3::data::map;
use std::hash;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct Tag(pub(super) u64);

impl map::Coded for Tag {
    fn code(&self) -> u64 {
        self.0
    }
}

/// a key with its hash beside it, asked for once
#[derive(Clone)]
pub(crate) struct Key<K> {
    pub(crate) own: K,
    pub(super) tag: Tag,
}

impl<K: hash::Hash> Key<K> {
    pub(crate) fn new(seed: &cache::Seed, own: K) -> Self {
        use std::hash::BuildHasher as _;
        let tag = Tag(seed.hash_one(&own));
        Self { own, tag }
    }
}

impl<K> Key<K> {
    pub(crate) const fn lend(&self) -> Key<&K> {
        let Self { own, tag } = self;
        Key { own, tag: *tag }
    }
}

impl<K> hash::Hash for Key<K> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        state.write_u64(self.tag.0);
    }
}

impl<K: Eq> PartialEq for Key<K> {
    fn eq(&self, other: &Self) -> bool {
        self.tag == other.tag && self.own == other.own
    }
}

impl<K: Eq> Eq for Key<K> {}
