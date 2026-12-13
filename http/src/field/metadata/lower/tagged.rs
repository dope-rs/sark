use crate::field::{
    head,
    metadata::{
        block,
        hpack::huffman::decoder,
        lower::{self, Commit, Lease, Payload},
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
    known: head::Name,
    tag: storage::Tag,
    indexing: crate::field::Indexing,
}

impl Tagged {
    pub(in crate::field::metadata) fn begin(
        lease: &mut Lease,
        known: head::Name,
        tag: storage::Tag,
        indexing: crate::field::Indexing,
    ) -> Result<Self, lower::Error> {
        lease
            .try_begin(tag.prefix_u32(0, indexing))
            .map_err(|cause| lower::Error::Capacity { cause })?;
        Ok(Self {
            known,
            tag,
            indexing,
        })
    }
}

impl Payload for Tagged {
    fn cancel(self, lease: &mut Lease, _: &mut storage::Scratch) {
        let _ = lease.cancel();
    }

    fn feed(
        &mut self,
        lease: &mut Lease,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        let current = lease.owner().len();
        let edit = lease
            .try_edit()
            .map_err(|cause| lower::StringError::Store(lower::Error::Edit(cause)))?;
        let rest = cursor.remaining();
        match cursor.feed_into(input, edit) {
            Ok((_, mut edit)) => {
                if matches!(cursor.completion(), strings::Completion::Complete) {
                    *edit.prefix() = self
                        .tag
                        .prefix_u32(cursor.decoded_len() as u32, self.indexing);
                }
                edit.commit();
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
        lease: &mut Lease,
        scratch: &mut storage::Scratch,
    ) {
        let (range, bytes) = lease.value();
        let span = record::Span::from_slice(bytes);
        let keep = if self.known == head::Name::Path && self.tag == storage::Tag::PATH {
            state.path(span, range.clone())
        } else {
            let value = block::Valued::from(span);
            rules::Validate::value(state, value.validation());
            state.retain::<A>(
                self.known,
                value,
                lease.owner().as_slice(),
                scratch.authority(),
            )
        };
        match keep {
            rules::Retention::Discard => self.cancel(lease, scratch),
            rules::Retention::Retain => state.store(
                self.known,
                rules::Store::Tagged(self.tag),
                range,
                lease.owner(),
            ),
        }
    }
}

impl<C: block::Initial> Commit<fixed::Discard<C>> for Tagged {
    fn commit<A: rules::Push>(
        self,
        state: &mut fixed::Discard<C>,
        lease: &mut Lease,
        scratch: &mut storage::Scratch,
    ) {
        let (range, bytes) = lease.value();
        let value = block::Valued::from(record::Span::from_slice(bytes));
        rules::Validate::value(state, value.validation());
        match state.retain::<A>(
            self.known,
            value,
            lease.owner().as_slice(),
            scratch.authority(),
        ) {
            rules::Retention::Discard => self.cancel(lease, scratch),
            rules::Retention::Retain => state.store(range),
        }
    }
}
