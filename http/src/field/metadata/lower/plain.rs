use core::mem;

use crate::field::{
    self, head,
    metadata::{
        block,
        map::record,
        packed::prefix::Prefix,
        section::{rules, state::fixed, storage},
    },
};
use o3::buffer::{pool, write::consume};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Name(usize),
    Value(usize),
    Layout([usize; 3]),
    Write(consume::Error),
}

impl<C: block::Initial, S: rules::RawSelection> fixed::Raw<C, S> {
    pub(in crate::field::metadata) fn push_field<A: rules::Push>(
        &mut self,
        lease: &mut pool::Span,
        scratch: &storage::Scratch,
        known: head::Name,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Error> {
        let name_len = name.len();
        let data_len = value.len();
        let prefix = Prefix::try_new(name_len, data_len, indexing)?.to_bytes();
        let start = lease.len();
        let value_at = start
            .checked_add(Prefix::LEN)
            .and_then(|start| start.checked_add(name_len))
            .ok_or(Error::Layout([start, name_len, data_len]))?;
        value_at
            .checked_add(data_len)
            .ok_or(Error::Layout([start, name_len, data_len]))?;
        let (name_a, name_b) = name.parts();
        let (value_a, value_b) = value.parts();
        let append = pool::Append::try_prefixed(lease, prefix, [name_a, name_b, value_a, value_b])
            .map_err(Error::Write)?;
        append.commit();
        let end = lease.len();
        match self.retain::<A>(
            known,
            record::View::new(name, value).with_index(indexing),
            lease.as_slice(),
            scratch.authority(),
        ) {
            rules::Retention::Discard => lease.truncate(start),
            rules::Retention::Retain => self.store(known, value_at..end),
        }
        Ok(())
    }
}

const _: () = assert!(mem::size_of::<Error>() == 4 * mem::size_of::<usize>());
