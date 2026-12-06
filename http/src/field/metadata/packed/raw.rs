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

impl<'a> From<&'a map::Fields> for Iter<'a> {
    fn from(fields: &'a map::Fields) -> Self {
        Self {
            current: fields.as_bytes(),
        }
    }
}

impl<'a, S: AsRef<[u8]>, const PREFIX: usize> From<&'a Decoded<S, PREFIX>> for Iter<'a> {
    fn from(owner: &'a Decoded<S, PREFIX>) -> Self {
        // SAFETY: Decoded retains complete records following its admitted prefix.
        let current = unsafe { owner.as_ref().get_unchecked(PREFIX..) };
        Self { current }
    }
}

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current.is_empty() {
            return None;
        }
        // SAFETY: both admitted storage producers write complete, untagged records.
        Some(unsafe { Self::tagged::<0>(&mut self.current) }.0)
    }
}

impl<'a> Iter<'a> {
    pub(in crate::field::metadata) fn value(mut self, name: &[u8]) -> Option<&'a [u8]> {
        self.find(|field| field.name == name)
            .map(|field| field.value)
    }

    /// Takes the first packed record and returns its name-length tag.
    /// # Safety
    /// Its prefix must hold a valid indexing byte and in-bounds lengths after clearing `TAG`.
    pub unsafe fn tagged<const TAG: u32>(fields: &mut &'a [u8]) -> (Entry<'a>, bool) {
        // SAFETY: the caller admits the complete prefix, indexing discriminant and both extents.
        unsafe {
            let (header, payload) = fields.split_at_unchecked(Prefix::LEN);
            let prefix = &*header.as_ptr().cast::<[u8; Prefix::LEN]>();
            let indexing = header.as_ptr().add(8).cast::<Indexing>().read();
            let prefix = Prefix::decode(prefix, indexing);
            let (name, bytes) = payload.split_at_unchecked((prefix.name_len() & !TAG) as usize);
            let (value, rest) = bytes.split_at_unchecked(prefix.value_len() as usize);
            *fields = rest;
            (
                Entry::new(name, value).with_index(prefix.indexing()),
                prefix.name_len() & TAG != 0,
            )
        }
    }
}

const _: () = assert!(mem::size_of::<Iter<'static>>() == mem::size_of::<&[u8]>());
