use core::mem::MaybeUninit;
use o3::mem::{self, slot};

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
        mut self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, Failure<lower::Error>> {
        self.phase = self
            .phase
            .feed_all::<A>(&mut self.budget, parts, &mut self.header)?;
        Ok(self)
    }

    pub fn finish(
        self,
        idle: mem::raw::Vacant<'_, impl From<(Decoder, storage::Scratch)>>,
    ) -> Result<(Final<P, C>, Admission), Failure<lower::Error>> {
        let mut place = MaybeUninit::uninit();
        let mut header = slot::raw::Vacant::new(&mut place).insert(self.header);
        let decoder = self
            .phase
            .finish(header.get_mut())
            .map_err(Failure::Decode)?;
        Header::finish(header, decoder, self.budget.admission, idle)
    }

    pub fn discard(mut self) -> Result<(Decoder, storage::Scratch), Error> {
        let decoder = self.phase.finish(&mut self.header)?;
        Ok((decoder, self.header.recycle()))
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

    pub fn feed_all<'a>(
        mut self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, Error> {
        self.phase = self
            .phase
            .feed_all::<rules::RejectPush>(&mut self.budget, parts, &mut ())?;
        Ok(self)
    }

    pub fn finish(self) -> Result<Decoder, Error> {
        self.phase.finish(&mut ())
    }
}
