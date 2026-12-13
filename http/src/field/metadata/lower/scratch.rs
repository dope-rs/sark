use core::mem;

use o3::buffer::write;

use crate::field::{
    self, head,
    metadata::{
        block,
        hpack::huffman::decoder,
        lower::{self, Commit, Lease, Payload},
        map::record,
        section::{rules, state, storage},
        strings,
    },
};

pub struct Scratch {
    bytes: Vec<u8>,
    indexing: field::Indexing,
}

impl Scratch {
    pub(in crate::field::metadata) fn begin(
        scratch: &mut storage::Scratch,
        indexing: field::Indexing,
    ) -> Self {
        let mut bytes = mem::take(&mut scratch.authority);
        bytes.clear();
        Self { bytes, indexing }
    }
}

impl<P: rules::Plan, C: block::Initial> Commit<state::Decoder<P, C>> for Scratch {
    fn commit<A: rules::Push>(
        mut self,
        state: &mut state::Decoder<P, C>,
        lease: &mut Lease,
        scratch: &mut storage::Scratch,
    ) {
        let value = block::Valued::from(record::Span::from_slice(&self.bytes));
        rules::Validate::value(state, value.validation());
        let lease = lease.owner();
        match state.retain::<A>(head::Name::Authority, value, lease.as_slice(), &self.bytes) {
            rules::Retention::Discard => self.bytes.clear(),
            rules::Retention::Retain => state.store(
                head::Name::Authority,
                rules::Store::Scratch,
                0..self.bytes.len(),
                lease,
            ),
        }
        scratch.indexing = self.indexing;
        scratch.authority = self.bytes;
    }
}

impl Payload for Scratch {
    fn cancel(mut self, _: &mut Lease, scratch: &mut storage::Scratch) {
        self.bytes.clear();
        scratch.authority = self.bytes;
    }

    fn feed(
        &mut self,
        _: &mut Lease,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        let bound = cursor
            .output_bound(input.len())
            .map_err(lower::StringError::Bound)?;
        storage::try_reserve(&mut self.bytes, bound)
            .map_err(|cause| lower::StringError::Store(lower::Error::Scratch(cause)))?;
        let current = self.bytes.len();
        let rest = cursor.remaining();
        let sink = write::Reserved::from(&mut self.bytes).into_staged();
        match cursor.feed_into(input, sink) {
            Ok((_, sink)) => {
                sink.commit();
                Ok(())
            }
            Err(decoder::Failure {
                sink,
                cause,
                progress,
            }) => {
                let stored = [current, current + sink.len()];
                sink.commit();
                match cause {
                    decoder::DecodeError::InvalidEncoding(cause) => {
                        Err(lower::StringError::Decode {
                            cause: decoder::DecodeError::InvalidEncoding(cause),
                            progress,
                        })
                    }
                    decoder::DecodeError::Sink(cause) => {
                        Err(lower::StringError::Store(lower::Error::SinkProgress {
                            cause,
                            stored,
                            remaining: rest,
                            input: [input.len(), progress.consumed(), progress.decoded()],
                        }))
                    }
                }
            }
        }
    }
}
