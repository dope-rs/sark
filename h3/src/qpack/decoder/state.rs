use o3::buffer::storage::inline;
use sark_http::field::metadata::integer;

use crate::qpack::{self, stream};

pub(crate) const CAPACITY: usize = inline::CAPACITY;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Status {
    #[default]
    Clear,
    Blocked(stream::Capacity),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    Capacity(stream::Capacity),
    Increment { pending: u64, additional: u64 },
}

pub(crate) struct State {
    bytes: inline::Bytes<CAPACITY>,
    tail_start: u8,
    tail_increment: u64,
}

pub(crate) struct Candidate<'a> {
    owner: &'a mut State,
    push: Push,
}

struct Push {
    start: u8,
    instruction: stream::Instruction,
}

impl Push {
    fn try_new(state: &State, inst: stream::Instruction) -> Result<Self, Error> {
        let (start, inst) = match (state.tail_start, inst) {
            (start, stream::Instruction::InsertCountIncrement { increment: amount })
                if start != State::NO_TAIL =>
            {
                let amount = amount
                    .checked_add(state.tail_increment)
                    .ok_or(Error::Increment {
                        pending: state.tail_increment,
                        additional: amount.get(),
                    })?;
                (
                    start,
                    stream::Instruction::InsertCountIncrement { increment: amount },
                )
            }
            (_, inst) => (state.bytes.len() as u8, inst),
        };
        Ok(Self {
            start,
            instruction: inst,
        })
    }

    /// Room this instruction retains under the QPACK limit and the inline owner.
    ///
    /// `None` means the instruction's retained start is already past the limit, so
    /// its encoding can never fit; the caller must reject rather than clamp.
    fn room(&self, limit: usize) -> Option<usize> {
        limit.min(CAPACITY).checked_sub(usize::from(self.start))
    }

    /// Reports whether the retained room admits this instruction's encoding.
    fn fits(&self, limit: usize, len: usize) -> bool {
        match self.room(limit) {
            Some(room) => len <= room,
            None => false,
        }
    }
}

impl State {
    const NO_TAIL: u8 = u8::MAX;

    pub(crate) const fn new() -> Self {
        Self {
            bytes: inline::Bytes::new(),
            tail_start: Self::NO_TAIL,
            tail_increment: 0,
        }
    }

    pub(crate) fn try_prepare(
        &mut self,
        inst: stream::Instruction,
        limit: usize,
    ) -> Result<Candidate<'_>, Error> {
        let push = Push::try_new(self, inst)?;
        let len = push.instruction.encoded_len();
        if !push.fits(limit, len) {
            return Err(Error::Capacity(stream::Capacity {
                len: push.start,
                additional: len as u8,
                limit: limit.min(CAPACITY) as u8,
            }));
        }
        Ok(Candidate { owner: self, push })
    }

    pub(crate) fn can_prepare(&self, inst: stream::Instruction, limit: usize) -> bool {
        let Ok(push) = Push::try_new(self, inst) else {
            return false;
        };
        push.fits(limit, push.instruction.encoded_len())
    }

    pub(crate) fn try_prefix(&mut self, prefix: u8, limit: usize) -> Result<qpack::Growth, Error> {
        let mut bytes = inline::Bytes::new();
        if bytes
            .try_replace(0, limit, [&[prefix], self.bytes.as_ref()])
            .is_err()
        {
            return Err(Error::Capacity(stream::Capacity {
                len: self.bytes.len() as u8,
                additional: 1,
                limit: limit.min(CAPACITY) as u8,
            }));
        }
        let tail = if self.tail_start == Self::NO_TAIL {
            Self::NO_TAIL
        } else {
            self.tail_start + 1
        };
        self.bytes = bytes;
        self.tail_start = tail;
        Ok(qpack::Growth::new(1))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) const fn inline(&self) -> &inline::Bytes<CAPACITY> {
        &self.bytes
    }

    pub(crate) const fn bytes(&self) -> inline::Bytes<CAPACITY> {
        self.bytes
    }

    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.tail_start = Self::NO_TAIL;
        self.tail_increment = 0;
    }
}

impl Candidate<'_> {
    pub(crate) fn commit(self) -> qpack::Growth {
        let Self { owner, push } = self;
        let (encoded, tail, amount): (inline::Bytes<MAX_INSTRUCTION>, _, _) = match push.instruction
        {
            stream::Instruction::SectionAcknowledgment { stream_id: id } => (
                integer::PrefixedInt::<7>::new(id).pack(0x80),
                State::NO_TAIL,
                0,
            ),
            stream::Instruction::StreamCancellation { stream_id: id } => (
                integer::PrefixedInt::<6>::new(id).pack(0x40),
                State::NO_TAIL,
                0,
            ),
            stream::Instruction::InsertCountIncrement { increment: amount } => (
                integer::PrefixedInt::<6>::new(amount.get()).pack(0),
                push.start,
                amount.get(),
            ),
        };
        let before = owner.bytes.len();
        owner.bytes.truncate(usize::from(push.start));
        let mut append = owner.bytes.fit(encoded.len());
        for (slot, byte) in append.as_mut().iter_mut().zip(encoded.as_ref()) {
            *slot = *byte;
        }
        append.commit();
        owner.tail_start = tail;
        owner.tail_increment = amount;
        qpack::Growth::new(owner.bytes.len() - before)
    }
}

const _: () = {
    assert!(CAPACITY < u8::MAX as usize);
    assert!(core::mem::size_of::<State>() <= 6 * core::mem::size_of::<usize>());
};

const MAX_INSTRUCTION: usize = {
    let six = integer::PrefixedInt::<6>::new(u64::MAX).encoded_len().get();
    let seven = integer::PrefixedInt::<7>::new(u64::MAX).encoded_len().get();
    if six > seven { six } else { seven }
};

const _: () = assert!(MAX_INSTRUCTION <= u8::MAX as usize);
