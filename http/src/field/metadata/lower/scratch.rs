use core::mem;

use o3::buffer::{pool, write};

use crate::field::{
    self, head,
    metadata::{
        block,
        hpack::huffman::decoder,
        lower::{self, Commit, Payload},
        map::record,
        section::{rules, state, storage},
        strings,
    },
};

pub struct Scratch {
    bytes: Vec<u8>,
    scan: block::Value,
    indexing: field::Indexing,
}

impl Scratch {
    pub(in crate::field::metadata) fn begin(
        scratch: &mut storage::Scratch,
        indexing: field::Indexing,
    ) -> Self {
        let mut bytes = mem::take(&mut scratch.authority);
        bytes.clear();
        Self {
            bytes,
            scan: block::Value::new(),
            indexing,
        }
    }
}

impl<P: rules::Plan, C: block::Initial> Commit<state::Decoder<P, C>> for Scratch {
    fn commit<A: rules::Push>(
        mut self,
        state: &mut state::Decoder<P, C>,
        lease: &mut pool::Span,
        scratch: &mut storage::Scratch,
    ) {
        rules::Validate::value(state, self.scan.finish());
        let value = record::Span::from_slice(&self.bytes);
        match state.retain::<A>(
            head::Name::Authority,
            record::View::new(record::Span::from_slice(&[]), value).with_index(self.indexing),
            lease.as_slice(),
            &self.bytes,
        ) {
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
    fn cancel(mut self, _: &mut pool::Span, scratch: &mut storage::Scratch) {
        self.bytes.clear();
        scratch.authority = self.bytes;
    }

    fn feed(
        &mut self,
        _: &mut pool::Span,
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
        let sink = lower::Writer {
            bytes: write::Reserved::from(&mut self.bytes).into_staged(),
            scan: &mut self.scan,
        };
        match cursor.feed_into(input, sink) {
            Ok((_, sink)) => {
                sink.bytes.commit();
                Ok(())
            }
            Err(decoder::Failure {
                sink,
                cause,
                progress,
            }) => {
                let stored = [current, current + sink.bytes.len()];
                sink.bytes.commit();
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
