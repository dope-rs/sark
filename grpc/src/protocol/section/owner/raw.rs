use core::slice;

use sark_http::field::{
    Indexing,
    metadata::{map::record::Entry, packed::prefix::Prefix},
};

use crate::protocol::section::{JOINED, owner::Valid, part::End, seal};

pub(crate) fn entries(owner: Option<&Valid>) -> impl Iterator<Item = Entry<'_>> {
    let fields = match owner {
        // SAFETY: Valid freezes the complete seal and admitted field sequence.
        Some(owner) => unsafe { owner.bytes().get_unchecked(seal::LEN..) },
        None => &[],
    };
    Iter {
        fields,
        parts: None,
    }
}

struct Iter<'a> {
    fields: &'a [u8],
    parts: Option<Parts<'a>>,
}

struct Parts<'a> {
    name: &'a [u8],
    rest: &'a [u8],
    indexing: Indexing,
    end: End,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let parts = match self.parts {
            Some(ref mut parts) => {
                if matches!(parts.end, End::Last) {
                    let field = Entry::new(parts.name, parts.rest).with_index(parts.indexing);
                    self.parts = None;
                    return Some(field);
                }
                parts
            }
            None => {
                let (field, joined) = self.field()?;
                if !joined {
                    return Some(field);
                }
                self.parts.insert(Parts {
                    name: field.name,
                    rest: field.value,
                    indexing: field.indexing,
                    end: End::More,
                })
            }
        };
        Some(parts.next())
    }
}

impl<'a> Iter<'a> {
    fn field(&mut self) -> Option<(Entry<'a>, bool)> {
        if self.fields.is_empty() {
            return None;
        }
        // SAFETY: Fold admits the complete prefix, indexing and both lengths.
        // Its immutable successor starts immediately after the packed value.
        unsafe {
            let prefix = self.fields.as_ptr();
            let name_len = prefix.cast::<u32>().read_unaligned();
            let size = prefix.add(4).cast::<u32>().read_unaligned();
            let indexing = prefix.add(8).cast::<Indexing>().read();
            let payload = self.fields.get_unchecked(Prefix::LEN..);
            let (name, bytes) = payload.split_at_unchecked((name_len & !JOINED) as usize);
            let (value, rest) = bytes.split_at_unchecked(size as usize);
            self.fields = rest;
            Some((
                Entry::new(name, value).with_index(indexing),
                name_len & JOINED != 0,
            ))
        }
    }
}

impl<'a> Parts<'a> {
    fn next(&mut self) -> Entry<'a> {
        let mut value = 0usize;
        let mut shift = 0;
        let end = self.rest.as_ptr_range().end;
        let mut cursor = self.rest.as_ptr();
        // SAFETY: Fold writes each non-final part as a complete usize-bounded
        // varint followed by its decoded bytes. The last payload has no prefix.
        unsafe {
            loop {
                let byte = cursor.read();
                cursor = cursor.add(1);
                value |= usize::from(byte & 0x7f).wrapping_shl(shift);
                if byte & 0x80 == 0 {
                    break;
                }
                shift = shift.wrapping_add(7);
            }
            let len = value >> 1;
            let tail = cursor.add(len);
            self.rest = slice::from_raw_parts(tail, end.offset_from_unsigned(tail));
            self.end = if value & 1 == 0 { End::More } else { End::Last };
            Entry::new(self.name, slice::from_raw_parts(cursor, len)).with_index(self.indexing)
        }
    }
}

const _: () = assert!(size_of::<Iter<'static>>() == 7 * size_of::<usize>());
