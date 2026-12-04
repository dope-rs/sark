use o3::{buffer::pool, mem};

use crate::field::metadata::{
    block::{Connect, Initial, Kind},
    lower,
    section::{
        rules,
        state::decode::{Final, Sink},
        storage,
    },
};
use mode::Store;
use phase::Phase;

mod block;
mod decoder;
mod error;
mod limit;
pub(in crate::field::metadata) mod mode;
mod phase;
mod strings;

pub use block::Discard;
pub use decoder::Decoder;
pub use error::{Error, Failure};
pub use limit::Admission;

pub struct Header<P: rules::Policy, C: Initial> {
    fields: <Store<P, C> as mode::Kind>::Sink,
}

pub struct Block<P: rules::Policy, C: Initial> {
    phase: Phase<Store<P, C>>,
    budget: limit::Budget,
    header: Header<P, C>,
}

impl<P: rules::Policy, C: Initial> Header<P, C> {
    pub fn try_new(
        lease: pool::Span,
        kind: Kind,
        connect: Connect,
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

    pub fn into_block(self, decoder: Decoder) -> Block<P, C> {
        let budget = decoder.budget();
        Block {
            phase: Phase::new(decoder),
            budget,
            header: self,
        }
    }

    pub fn decode<A: rules::Push, E: From<Failure<lower::Error>>>(
        mut self,
        decoder: Decoder,
        input: &[u8],
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), E> {
        let mut budget = decoder.budget();
        let decoder =
            match decoder.decode_to::<Store<P, C>, A>(input, &mut budget, &mut self.fields) {
                Ok(decoder) => decoder,
                Err(cause) => {
                    drop(self.recycle());
                    return Err(cause.into());
                }
            };
        self.finish(decoder, budget.admission, idle)
    }

    fn finish<E: From<Failure<lower::Error>>>(
        self,
        decoder: Decoder,
        admit: Admission,
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), E> {
        let (state, writer, mut scratch) = self.fields;
        let head = state
            .seal(writer, &mut scratch)
            .map_err(|cause| Failure::Sink(cause.into()))?;
        idle.insert((decoder, scratch).into());
        Ok((head, admit))
    }

    fn recycle(self) -> storage::Scratch {
        let (state, writer, mut scratch) = self.fields;
        drop(state);
        drop(writer);
        scratch.clear();
        scratch
    }
}

impl<P: rules::Policy, C: Initial> Block<P, C> {
    pub fn feed_all<'a, A: rules::Push>(
        self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, Failure<lower::Error>> {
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

    pub fn finish<E: From<Failure<lower::Error>>>(
        self,
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), E> {
        let Self {
            phase,
            budget,
            mut header,
        } = self;
        let decoder = match phase.finish(&mut header.fields) {
            Ok(decoder) => decoder,
            Err(cause) => {
                drop(header.recycle());
                return Err(Failure::Decode(cause).into());
            }
        };
        header.finish(decoder, budget.admission, idle)
    }

    pub fn discard(self) -> Result<(Decoder, storage::Scratch), Error> {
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
