use crate::field::metadata::section::rules;

use super::{self as decode, limit, mode, phase::Phase};

pub struct Discard {
    phase: Phase<mode::Discard>,
    budget: limit::Budget,
}

impl Discard {
    pub fn new(decoder: decode::Decoder) -> Self {
        let budget = decoder.budget();
        Self {
            phase: Phase::new(decoder),
            budget,
        }
    }

    pub fn feed_all<'a>(
        self,
        parts: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Self, decode::Error> {
        let Self { phase, mut budget } = self;
        let phase = phase.feed_all::<rules::RejectPush>(&mut budget, parts, &mut ())?;
        Ok(Self { phase, budget })
    }

    pub fn finish(self) -> Result<decode::Decoder, decode::Error> {
        self.phase.finish(&mut ())
    }
}
