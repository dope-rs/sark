use o3::buffer::{pool, write};
use write::SpareExt as _;

use crate::field::{
    head,
    metadata::{
        block,
        huffman::decoder,
        lower,
        map::record,
        section::{
            rules,
            state::{self, fixed},
            storage,
        },
        strings,
    },
};

#[must_use = "finish, continue, or roll back the tagged field"]
pub struct Tagged {
    start: usize,
    known: head::Name,
    tag: storage::Tag,
    indexing: crate::field::Indexing,
    scan: block::Value,
}

impl Tagged {
    pub(in crate::field::metadata) fn begin(
        lease: &mut pool::Span,
        known: head::Name,
        tag: storage::Tag,
        indexing: crate::field::Indexing,
    ) -> Result<Self, lower::Error> {
        let start = lease.len();
        pool::Append::try_prefixed(lease, tag.prefix_u32(0, indexing), [])
            .map_err(|cause| lower::Error::Capacity { cause })?
            .commit();
        Ok(Self {
            start,
            known,
            tag,
            indexing,
            scan: block::Value::new(),
        })
    }

    fn value_at(&self) -> usize {
        self.start + storage::Tag::PREFIX_LEN
    }

    pub(in crate::field::metadata) fn try_string(
        &mut self,
        lease: &mut pool::Span,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        let current = lease.len();
        let edit = lease
            .try_prefix::<{ storage::Tag::PREFIX_LEN }>(self.start)
            .map_err(|cause| lower::StringError::Store(lower::Error::Edit(cause)))?;
        let remaining = cursor.remaining();
        match cursor.feed_into(input, edit) {
            Ok((_, mut edit)) => {
                if matches!(cursor.completion(), strings::Completion::Complete) {
                    let len = current - self.value_at() + edit.len();
                    edit.prefix()
                        .copy_from_slice(&self.tag.prefix_u32(len as u32, self.indexing));
                }
                edit.commit();
                // SAFETY: this edit only appends to the exclusively held span.
                self.scan
                    .extend(unsafe { lease.as_slice().get_unchecked(current..) });
                Ok(())
            }
            Err(decoder::Failure {
                sink,
                cause,
                progress,
            }) => match cause {
                decoder::DecodeError::InvalidEncoding(cause) => Err(lower::StringError::Decode {
                    cause: decoder::DecodeError::InvalidEncoding(cause),
                    progress,
                }),
                decoder::DecodeError::Sink(cause) => {
                    Err(lower::StringError::Store(lower::Error::SinkProgress {
                        cause,
                        stored: [current, current + sink.len()],
                        remaining,
                        input: [input.len(), progress.consumed(), progress.decoded()],
                    }))
                }
            },
        }
    }

    pub(in crate::field::metadata) fn finish<P: rules::Plan, A: rules::Push, C: block::Initial>(
        self,
        lease: &mut pool::Span,
        scratch: &storage::Scratch,
        state: &mut state::Decoder<P, C>,
    ) {
        let range = self.value_at()..lease.len();
        let bytes = lease.as_slice();
        // SAFETY: begin committed this prefix in this lease; native phase only appends,
        // and rollback consumes the payload before the lease can be reused.
        let value = unsafe { bytes.get_unchecked(range.clone()) };
        let field = record::View::new(
            record::Span::from_slice(&[]),
            record::Span::from_slice(value),
        )
        .with_index(self.indexing);
        rules::Validate::value(state, self.scan.finish());
        let keep = if self.known == head::Name::Path && self.tag == storage::Tag::PATH {
            state.path(field.value, range.start)
        } else {
            state.retain::<A>(self.known, field, bytes, scratch.authority())
        };
        match keep {
            rules::Retention::Discard => self.rollback(lease),
            rules::Retention::Retain => {
                state.store(self.known, rules::Store::Tagged(self.tag), range, bytes)
            }
        }
    }

    pub(in crate::field::metadata) fn omit<A: rules::Push, C: block::Initial>(
        self,
        lease: &mut pool::Span,
        scratch: &storage::Scratch,
        state: &mut fixed::Discard<C>,
    ) {
        let range = self.value_at()..lease.len();
        let bytes = lease.as_slice();
        // SAFETY: this native payload still owns the same append-only field lease.
        let value = unsafe { bytes.get_unchecked(range.clone()) };
        let field = record::View::new(
            record::Span::from_slice(&[]),
            record::Span::from_slice(value),
        )
        .with_index(self.indexing);
        rules::Validate::value(state, self.scan.finish());
        match state.retain::<A>(self.known, field, bytes, scratch.authority()) {
            rules::Retention::Discard => self.rollback(lease),
            rules::Retention::Retain => state.store(range),
        }
    }

    pub(in crate::field::metadata) fn rollback(self, lease: &mut pool::Span) {
        lease.truncate(self.start);
    }
}
