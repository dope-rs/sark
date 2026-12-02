use o3::buffer::pool;

use crate::field::{
    self, head,
    metadata::{
        block, lower,
        map::record,
        section::{rules, state::fixed, storage},
    },
};

impl<C: block::Initial> fixed::Discard<C> {
    pub(in crate::field::metadata) fn push_authority<A: rules::Push>(
        &mut self,
        lease: &mut pool::Span,
        scratch: &storage::Scratch,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), lower::Error> {
        let start = lease.len();
        let len = value.len();
        let prefix = storage::Tag::AUTHORITY
            .prefix_with(len, indexing)
            .ok_or(lower::Error::Prefix(storage::Tag::AUTHORITY, len))?;
        let value_at = start
            .checked_add(prefix.len())
            .ok_or(lower::Error::Layout([start, name.len(), len]))?;
        value_at
            .checked_add(len)
            .ok_or(lower::Error::Layout([start, name.len(), len]))?;
        let (first, second) = value.parts();
        let append = pool::Append::try_prefixed(lease, prefix, [first, second])
            .map_err(lower::Error::Write)?;
        match self.retain::<A>(
            head::Name::Authority,
            record::View::new(name, value).with_index(indexing),
            append.as_slice(),
            scratch.authority(),
        ) {
            rules::Retention::Discard => {}
            rules::Retention::Retain => {
                append.commit();
                self.store(value_at..lease.len());
            }
        }
        Ok(())
    }
}
