use o3::buffer::{pool, write};
use write::SpareExt as _;

use crate::field::{
    head,
    metadata::{
        block,
        hpack::huffman::decoder,
        lower::{self, Commit, Payload},
        section::{
            rules,
            state::{self, fixed},
            storage,
        },
        strings,
    },
};

mod sealed;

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
}

impl Payload for Tagged {
    fn cancel(self, lease: &mut pool::Span, _: &mut storage::Scratch) {
        lease.truncate(self.start);
    }

    fn feed(
        &mut self,
        lease: &mut pool::Span,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        let current = lease.len();
        let edit = lease
            .try_prefix::<{ storage::Tag::PREFIX_LEN }>(self.start)
            .map_err(|cause| lower::StringError::Store(lower::Error::Edit(cause)))?;
        let rest = cursor.remaining();
        let mut scan = self.scan;
        let sink = lower::Writer {
            bytes: edit,
            scan: &mut scan,
        };
        match cursor.feed_into(input, sink) {
            Ok((_, sink)) => {
                let mut edit = sink.bytes;
                if matches!(cursor.completion(), strings::Completion::Complete) {
                    let len = current - self.value_at() + edit.len();
                    edit.prefix()
                        .copy_from_slice(&self.tag.prefix_u32(len as u32, self.indexing));
                }
                edit.commit();
                self.scan = scan;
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
                        stored: [current, current + sink.bytes.len()],
                        remaining: rest,
                        input: [input.len(), progress.consumed(), progress.decoded()],
                    }))
                }
            },
        }
    }
}

impl<P: rules::Plan, C: block::Initial> Commit<state::Decoder<P, C>> for Tagged {
    fn commit<A: rules::Push>(
        self,
        state: &mut state::Decoder<P, C>,
        lease: &mut pool::Span,
        scratch: &mut storage::Scratch,
    ) {
        let (range, field) = sealed::value(&self, lease);
        rules::Validate::value(state, self.scan.finish());
        let keep = if self.known == head::Name::Path && self.tag == storage::Tag::PATH {
            state.path(field.value, range.start)
        } else {
            state.retain::<A>(self.known, field, lease.as_slice(), scratch.authority())
        };
        match keep {
            rules::Retention::Discard => self.cancel(lease, scratch),
            rules::Retention::Retain => {
                state.store(self.known, rules::Store::Tagged(self.tag), range, lease)
            }
        }
    }
}

impl<C: block::Initial> Commit<fixed::Discard<C>> for Tagged {
    fn commit<A: rules::Push>(
        self,
        state: &mut fixed::Discard<C>,
        lease: &mut pool::Span,
        scratch: &mut storage::Scratch,
    ) {
        let (range, field) = sealed::value(&self, lease);
        rules::Validate::value(state, self.scan.finish());
        match state.retain::<A>(self.known, field, lease.as_slice(), scratch.authority()) {
            rules::Retention::Discard => self.cancel(lease, scratch),
            rules::Retention::Retain => state.store(range),
        }
    }
}
