use o3::mem;

use crate::field::metadata::{
    block::Initial,
    lower,
    section::{rules, state::decode::Final, storage},
};
use phase::Phase;

mod decoder;
mod error;
mod header;
mod limit;
pub(in crate::field::metadata) mod mode;
mod phase;
mod strings;

pub use decoder::Decoder;
pub use error::Error;
pub use header::Header;

#[derive(Debug, PartialEq, Eq)]
pub enum Failure<E> {
    Decode(Error),
    Sink(E),
}

impl<E> From<Error> for Failure<E> {
    fn from(cause: Error) -> Self {
        Self::Decode(cause)
    }
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Admission {
    Admitted,
    Exceeded,
}

pub struct Block<P: rules::Policy, C: Initial> {
    phase: Phase<Header<P, C>>,
    budget: limit::Budget,
    header: Header<P, C>,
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
        let phase = phase.feed_all::<A>(&mut budget, parts, &mut header)?;
        Ok(Self {
            phase,
            budget,
            header,
        })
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
        let decoder = match phase.finish(&mut header) {
            Ok(decoder) => decoder,
            Err(cause) => {
                drop(header);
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
        let decoder = phase.finish(&mut header)?;
        Ok((decoder, header.recycle()))
    }
}

pub struct Discard {
    phase: Phase<()>,
    budget: limit::Budget,
}

impl Discard {
    pub fn new(decoder: Decoder) -> Self {
        let budget = decoder.budget();
        Self {
            phase: Phase::new(decoder),
            budget,
        }
    }

    pub fn feed_all<'a>(self, parts: impl IntoIterator<Item = &'a [u8]>) -> Result<Self, Error> {
        let Self { phase, mut budget } = self;
        let phase = phase.feed_all::<rules::RejectPush>(&mut budget, parts, &mut ())?;
        Ok(Self { phase, budget })
    }

    pub fn finish(self) -> Result<Decoder, Error> {
        self.phase.finish(&mut ())
    }
}
