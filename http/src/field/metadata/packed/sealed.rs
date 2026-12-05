use std::mem;

use crate::field::{
    Indexing,
    metadata::{
        map::{self, record::Entry},
        packed::{Decoded, prefix::Prefix},
    },
};

#[derive(Clone, Copy)]
pub struct Iter<'a> {
    pub(super) current: &'a [u8],
}

impl<'a> Iter<'a> {
    pub(in crate::field::metadata) fn new(fields: &'a map::Fields) -> Self {
        Self {
            current: fields.as_bytes(),
        }
    }
}

pub(super) fn records<S: AsRef<[u8]>, const PREFIX: usize>(owner: &Decoded<S, PREFIX>) -> &[u8] {
    // SAFETY: every Decoded owns or borrows an admitted complete block with this exact prefix.
    unsafe { owner.as_ref().get_unchecked(PREFIX..) }
}

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current.is_empty() {
            return None;
        }
        // SAFETY: only finished packed owners and transactional map writers create
        // this iterator. Every nonempty suffix retains a complete canonical prefix.
        let prefix = unsafe { &*self.current.as_ptr().cast::<[u8; Prefix::LEN]>() };
        let prefix = Prefix::decode(prefix, Indexing::from_never(prefix[8] != 0));
        let name_end = Prefix::LEN + prefix.name_len() as usize;
        let end = name_end + prefix.value_len() as usize;
        // SAFETY: the same admission proves both payload lengths within this
        // immutable suffix. Advancing by the whole record preserves that proof.
        let field = unsafe {
            let field = Entry::new(
                self.current.get_unchecked(Prefix::LEN..name_end),
                self.current.get_unchecked(name_end..end),
            )
            .with_index(prefix.indexing());
            self.current = self.current.get_unchecked(end..);
            field
        };
        Some(field)
    }
}

const _: () = assert!(mem::size_of::<Iter<'static>>() == mem::size_of::<&[u8]>());
