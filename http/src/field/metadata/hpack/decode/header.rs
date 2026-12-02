use o3::buffer::pool;

use crate::field::metadata::{
    block, lower,
    section::{
        rules,
        state::decode::{Final, Sink},
        storage,
    },
};

use super::{
    self as decode, limit,
    mode::{Kind, Store},
    phase::Phase,
};

pub struct Header<P: rules::Policy, C: block::Initial> {
    fields: <Store<P, C> as Kind>::Sink,
}

pub struct Block<P: rules::Policy, C: block::Initial> {
    phase: Phase<Store<P, C>>,
    budget: limit::Budget,
    header: Header<P, C>,
}

impl<P: rules::Policy, C: block::Initial> Header<P, C> {
    pub fn try_new(
        lease: pool::Span,
        kind: block::Kind,
        connect: block::Connect,
        mut scratch: storage::Scratch,
    ) -> Result<Self, (storage::Scratch, lower::Error)> {
        let writer = match storage::Writer::try_new(lease) {
            Ok(writer) => writer,
            Err(cause) => return Err((scratch, lower::Error::Capacity { cause })),
        };
        scratch.clear();
        Ok(Self {
            fields: (
                <P::State<C> as Sink<P, C>>::h2(kind, connect),
                writer,
                scratch,
            ),
        })
    }

    pub fn into_block(self, decoder: decode::Decoder) -> Block<P, C> {
        let budget = decoder.budget();
        Block {
            phase: Phase::new(decoder),
            budget,
            header: self,
        }
    }

    pub fn decode<A: rules::Push>(
        mut self,
        decoder: decode::Decoder,
        input: &[u8],
    ) -> Result<
        (
            decode::Decoder,
            storage::Scratch,
            Final<P, C>,
            limit::Admission,
        ),
        decode::Failure<lower::Error>,
    > {
        let mut budget = decoder.budget();
        let decoder =
            match decoder.decode_to::<Store<P, C>, A>(input, &mut budget, &mut self.fields) {
                Ok(decoder) => decoder,
                Err(cause) => {
                    drop(self.recycle());
                    return Err(cause);
                }
            };
        let (scratch, head) = self.finish()?;
        Ok((decoder, scratch, head, budget.admission))
    }

    fn finish(self) -> Result<(storage::Scratch, Final<P, C>), decode::Failure<lower::Error>> {
        let (state, writer, mut scratch) = self.fields;
        let head = state
            .seal(writer, &mut scratch)
            .map_err(|cause| decode::Failure::Sink(cause.into()))?;
        Ok((scratch, head))
    }

    fn recycle(self) -> storage::Scratch {
        let (state, writer, mut scratch) = self.fields;
        drop(state);
        drop(writer);
        scratch.clear();
        scratch
    }
}

impl<P: rules::Policy, C: block::Initial> Block<P, C> {
    pub fn feed_all<'a, A: rules::Push>(
        self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, decode::Failure<lower::Error>> {
        let Self {
            phase,
            mut budget,
            mut header,
        } = self;
        match phase.feed_all::<A>(&mut budget, parts, &mut header.fields) {
            Ok(phase) => Ok(Self {
                phase,
                budget,
                header,
            }),
            Err(cause) => {
                drop(header.recycle());
                Err(cause)
            }
        }
    }

    pub fn finish(
        self,
    ) -> Result<
        (
            decode::Decoder,
            storage::Scratch,
            Final<P, C>,
            limit::Admission,
        ),
        decode::Failure<lower::Error>,
    > {
        let Self {
            phase,
            budget,
            mut header,
        } = self;
        let decoder = match phase.finish(&mut header.fields) {
            Ok(decoder) => decoder,
            Err(cause) => {
                drop(header.recycle());
                return Err(cause.into());
            }
        };
        let (scratch, head) = header.finish()?;
        Ok((decoder, scratch, head, budget.admission))
    }

    pub fn discard(self) -> Result<(decode::Decoder, storage::Scratch), decode::Error> {
        let Self {
            phase,
            budget: _,
            mut header,
        } = self;
        let result = phase.finish(&mut header.fields);
        let scratch = header.recycle();
        Ok((result?, scratch))
    }
}
