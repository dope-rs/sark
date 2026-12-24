use crate::hpack;
use std::cell;

/// facts of one sort that may have rows, each told by a number, in sets of `WAYS`
pub(crate) struct Facts<K, const WAYS: usize, const SETS: usize> {
    keys: [[cell::Cell<K>; WAYS]; SETS],
    names: [[cell::Cell<hpack::Name>; WAYS]; SETS],
}

/// a place for a fact that has no row
pub(crate) struct Free<'a, K> {
    fact: K,
    key: &'a cell::Cell<K>,
    name: &'a cell::Cell<hpack::Name>,
    /// what its row takes
    pub(super) room: hpack::Room,
}

impl<K> Free<'_, K> {
    pub(super) fn take(self, name: hpack::Name) {
        self.key.set(self.fact);
        self.name.set(name);
    }
}

impl<K: Default, const WAYS: usize, const SETS: usize> Default for Facts<K, WAYS, SETS> {
    fn default() -> Self {
        use std::array::from_fn;
        Self {
            keys: from_fn(|_set| from_fn(|_way| cell::Cell::default())),
            names: [const { [const { cell::Cell::new(hpack::Name::NONE) }; WAYS] }; SETS],
        }
    }
}

impl<K, const WAYS: usize, const SETS: usize> Facts<K, WAYS, SETS>
where
    K: Copy + Default + PartialEq + Into<u64>,
{
    /// the row of a fact, else its place if one is free
    #[inline(always)]
    pub(super) fn find(&self, fact: K, room: hpack::Room) -> Result<u8, Option<Free<'_, K>>> {
        let hash = fact.into().wrapping_mul(0x9e37) as u16;
        let set = (usize::from(hash) * SETS) >> 16;
        let (keys, names) = (&self.keys[set], &self.names[set]);
        let at = keys.iter().position(|key| key.get() == fact);
        if let Some(row) = at.and_then(|at| names[at].get().row()) {
            return Ok(row);
        }
        // they are taken from the first to the last
        let is_free = |name: &cell::Cell<hpack::Name>| name.get() == hpack::Name::NONE;
        if !names.last().is_some_and(is_free) {
            return Err(None);
        }
        let mut places = keys.iter().zip(names);
        let place = places.find(|(_key, name)| is_free(name));
        Err(place.map(|(key, name)| Free {
            fact,
            key,
            name,
            room,
        }))
    }

    /// more places, and these facts in them, which stand here no more
    pub(super) fn more<const MORE: usize>(&self) -> Facts<K, WAYS, MORE> {
        let more = Facts::default();
        let names = self.names.as_flattened();
        for (key, name) in self.keys.as_flattened().iter().zip(names) {
            if let Err(Some(place)) = more.find(key.get(), hpack::Room::default()) {
                place.take(name.replace(hpack::Name::NONE));
            }
        }
        more
    }

    pub(super) fn names(&self) -> &[cell::Cell<hpack::Name>] {
        self.names.as_flattened()
    }
}
