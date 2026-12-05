use table::{edit, state};

use crate::{
    field::metadata::{block, map::record},
    payload::compress::dynamic::{
        ENTRY_OVERHEAD, Field, Whole, field::NAME_LEN_MASK, hash, mode, table,
    },
};

pub(in crate::payload::compress::dynamic::table) struct Input<'a, 'field> {
    pub(in crate::payload::compress::dynamic::table) table: &'a mut table::Table<mode::Direct>,
    pub(in crate::payload::compress::dynamic::table) field: Field<'field>,
    pub(in crate::payload::compress::dynamic::table) digest: hash::Digest,
    pub(in crate::payload::compress::dynamic::table) size: state::Size,
}

impl<'a, 'field> Input<'a, 'field> {
    pub(in crate::payload::compress::dynamic::table) fn try_new(
        table: &'a mut table::Table<mode::Direct>,
        name: &'field [u8],
        value: &'field [u8],
    ) -> Result<Self, edit::Error> {
        let size = match Self::try_size(table, name.len(), value.len()) {
            Ok(size) => size,
            Err(error) => {
                table.storage.parts_mut().clear();
                return Err(error);
            }
        };
        let probe = table.probe(record::Entry::new(name, value));
        let proof = block::Name::classify(name);
        Ok(Self {
            digest: probe.digest(),
            field: Field {
                name: record::Span::from_slice(name),
                value: record::Span::from_slice(value),
                proof,
                validation: Whole::from_value(
                    proof,
                    block::Value::from_span(record::Span::from_slice(value)),
                ),
            },
            table,
            size,
        })
    }

    fn try_size(
        table: &table::Table<mode::Direct>,
        name: usize,
        value: usize,
    ) -> Result<state::Size, edit::Error> {
        if name > NAME_LEN_MASK as usize {
            return Err(edit::Error::Name {
                actual: name,
                limit: NAME_LEN_MASK as usize,
            });
        }
        let Some(data) = name.checked_add(value) else {
            return Err(edit::Error::Length { name, value });
        };
        let Some(required) = data.checked_add(ENTRY_OVERHEAD) else {
            return Err(edit::Error::Length { name, value });
        };
        let limit = table.max_size();
        if required > limit {
            return Err(edit::Error::Capacity { required, limit });
        }
        Ok(state::Size::from_data(data as u32))
    }

    pub(in crate::payload::compress::dynamic::table) fn insert(self) {
        let mut storage = &mut self.table.storage;
        loop {
            match state::Ready::admit(storage, self.size) {
                state::Admission::Evict(oldest) => storage = oldest.remove(),
                state::Admission::Ready(ready) => return ready.insert(self.field, self.digest),
            }
        }
    }
}
