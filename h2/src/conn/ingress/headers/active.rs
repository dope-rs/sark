use crate::block::Initial;
use sark_http::field::metadata::{
    hpack::decode,
    lower,
    section::{rules, storage},
};

use crate::conn::ingress::headers::Pending;

pub(super) struct Active<P: rules::Policy, K: Initial> {
    pub(super) pending: Pending,
    pub(super) source: Source<P, K>,
    pub(super) wire_len: usize,
}

pub(super) enum Source<P: rules::Policy, K: Initial> {
    Store(decode::Block<P, K>),
    Discard(decode::Discard, storage::Scratch),
}

impl<P: rules::Policy, K: Initial> Active<P, K> {
    pub(super) fn decode<'a, A: rules::Push>(
        self,
        parts: impl IntoIterator<Item = &'a [u8]>,
        wire_len: usize,
    ) -> Result<Self, decode::Failure<lower::Error>> {
        let Self {
            pending,
            source,
            wire_len: _,
        } = self;
        let source = match source {
            Source::Store(block) => Source::Store(block.feed_all::<A>(parts)?),
            Source::Discard(block, scratch) => {
                let block = block.feed_all(parts)?;
                Source::Discard(block, scratch)
            }
        };
        Ok(Self {
            pending,
            source,
            wire_len,
        })
    }
}
