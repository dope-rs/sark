use core::num::NonZero;
use o3::{
    base::num::bounded,
    depot::{
        self,
        index::Stored,
        map::keyed::exact::{self, Index as _},
        queue::links,
    },
};
use sark_core::manifold;

use crate::{
    conn::registry,
    stream::{Id, Nonzero, sealed},
};

/// ABA-safe active stream identity in one machine word.
/// The high word is the never-reused wire id; the low word is its stable
/// connection-local slot.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub(crate) id: Nonzero,
    pub(crate) slot: bounded::raw::U32<0, { u32::MAX - 1 }>,
}

impl Key {
    pub const fn id(self) -> Id {
        self.id.get()
    }

    #[doc(hidden)]
    pub fn identity(self) -> u64 {
        self.word().get()
    }
}

impl From<Key> for [u8; 0] {
    fn from(_: Key) -> Self {
        []
    }
}

impl From<Key> for links::Index {
    fn from(key: Key) -> Self {
        key.slot.into()
    }
}

impl PartialEq<Id> for Key {
    fn eq(&self, other: &Id) -> bool {
        self.id() == *other
    }
}

impl PartialEq<Key> for Id {
    fn eq(&self, other: &Key) -> bool {
        *self == other.id()
    }
}

// SAFETY: Stored identities come from the registered wire ID and physical slot.
unsafe impl depot::raw::Key for Key {
    type Raw = u64;
    const VACANT: u64 = 0;

    fn index(self) -> usize {
        self.slot.into_usize()
    }

    fn into_raw(self) -> u64 {
        self.word().get()
    }

    fn from_raw(stored: Stored<Self>) -> Self {
        let (id, slot) = registry::raw::decode_key(stored);
        Self {
            id: Nonzero(id),
            slot,
        }
    }
}

impl exact::Index for Key {
    fn index(self) -> usize {
        self.slot.into_usize()
    }

    fn word(self) -> NonZero<u64> {
        const WORD: NonZero<u64> = NonZero::<u64>::MIN.saturating_add(u32::MAX as u64);
        NonZero::<u64>::from(self.id.0).saturating_mul(WORD) | u64::from(self.slot.get())
    }

    fn key(word: exact::Stored<Self>) -> Self {
        let (id, slot) = sealed::parts(word);
        Self {
            id: Nonzero(id),
            slot,
        }
    }
}

impl manifold::raw::Key for Key {}

const _: () = assert!(core::mem::size_of::<Key>() == core::mem::size_of::<u64>());
const _: () = assert!(core::mem::size_of::<Option<Key>>() == core::mem::size_of::<u64>());
