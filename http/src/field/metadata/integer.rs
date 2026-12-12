use core::{convert::Infallible, iter, num::NonZero, ops::ControlFlow};

use o3::buffer::{storage::inline, write::Sink};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    NeedMore,
    Overflow(Overflow),
}

/// The exact byte and accumulator rejected by a prefixed integer continuation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Overflow {
    pub value: u64,
    pub shift: u32,
    pub byte: u8,
}

/// Base-128 continuation after a saturated HPACK/QPACK prefix.
/// Private transitions keep the shift within the `u64` bit width.
#[derive(Clone, Copy, Debug)]
pub struct Continuation {
    value: u64,
    shift: u32,
}

impl Continuation {
    pub const fn new(prefix: u64) -> Self {
        Self {
            value: prefix,
            shift: 0,
        }
    }

    pub(crate) fn try_feed(&mut self, input: &mut &[u8]) -> Result<ControlFlow<u64>, Overflow> {
        while let Some((&byte, tail)) = input.split_first() {
            *input = tail;
            if let ControlFlow::Break(value) = self.try_push(byte)? {
                return Ok(ControlFlow::Break(value));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Consumes one continuation byte, preserving the accumulator on failure.
    pub fn try_push(&mut self, byte: u8) -> Result<ControlFlow<u64>, Overflow> {
        let overflow = Overflow {
            value: self.value,
            shift: self.shift,
            byte,
        };
        let chunk = u64::from(byte & 0x7f);
        if chunk > u64::MAX >> self.shift {
            return Err(overflow);
        }
        let value = self
            .value
            .checked_add(chunk << self.shift)
            .ok_or(overflow)?;
        if byte & 0x80 == 0 {
            self.value = value;
            return Ok(ControlFlow::Break(value));
        }
        let shift = self.shift + 7;
        if shift >= u64::BITS {
            return Err(overflow);
        }
        self.value = value;
        self.shift = shift;
        Ok(ControlFlow::Continue(()))
    }
}

impl From<Overflow> for Error {
    fn from(cause: Overflow) -> Self {
        Self::Overflow(cause)
    }
}

const _: () = assert!(size_of::<Continuation>() == size_of::<(u64, u32)>());

/// An HPACK/QPACK integer whose prefix width is fixed by its type.
///
/// Every `u64` is representable; construction only records the wire format.
///
/// Invalid wire widths expose no safe constructor or codec.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PrefixedInt<const BITS: u8>(u64);

#[doc(hidden)]
pub trait Width {
    const MAX_PREFIX: u64;
}

impl Width for PrefixedInt<1> {
    const MAX_PREFIX: u64 = 1;
}
impl Width for PrefixedInt<2> {
    const MAX_PREFIX: u64 = 3;
}
impl Width for PrefixedInt<3> {
    const MAX_PREFIX: u64 = 7;
}
impl Width for PrefixedInt<4> {
    const MAX_PREFIX: u64 = 15;
}
impl Width for PrefixedInt<5> {
    const MAX_PREFIX: u64 = 31;
}
impl Width for PrefixedInt<6> {
    const MAX_PREFIX: u64 = 63;
}
impl Width for PrefixedInt<7> {
    const MAX_PREFIX: u64 = 127;
}
impl Width for PrefixedInt<8> {
    const MAX_PREFIX: u64 = 255;
}

impl<const BITS: u8> PrefixedInt<BITS>
where
    Self: Width,
{
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn encoded_len(self) -> NonZero<usize> {
        if self.0 < Self::MAX_PREFIX {
            return NonZero::<usize>::MIN;
        }
        let rest = self.0 - Self::MAX_PREFIX;
        NonZero::<usize>::MIN.saturating_add(1 + ((rest | 1).ilog2() / 7) as usize)
    }

    pub fn encode<W: Sink<Error = Infallible>>(self, prefix: u8, out: &mut W) {
        match self.try_encode(prefix, out) {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }

    /// Stops at the first rejected byte and preserves the destination's exact error.
    pub fn try_encode<W: Sink>(self, prefix: u8, out: &mut W) -> Result<(), W::Error> {
        self.octets(prefix)
            .try_for_each(|byte| out.write_byte(byte))
    }

    fn octets(self, prefix: u8) -> impl Iterator<Item = u8> {
        let first = prefix & !(Self::MAX_PREFIX as u8) | self.0.min(Self::MAX_PREFIX) as u8;
        let mut rest = self.0.checked_sub(Self::MAX_PREFIX);
        iter::once(first).chain(iter::from_fn(move || {
            let value = rest?;
            let more = value >= 128;
            rest = more.then_some(value >> 7);
            Some(value as u8 | (u8::from(more) << 7))
        }))
    }

    /// Encodes into an inline owner whose capacity admits every value of this width.
    pub fn pack<const CAP: usize>(self, prefix: u8) -> inline::Bytes<CAP> {
        const { assert!(PrefixedInt::<BITS>::new(u64::MAX).encoded_len().get() <= CAP) }
        let mut bytes = inline::Bytes::new();
        let mut append = bytes.fit(self.encoded_len().get());
        for (byte, slot) in self.octets(prefix).zip(append.as_mut()) {
            *slot = byte;
        }
        append.commit();
        bytes
    }

    /// Advances the input only after a complete integer has been admitted.
    pub fn take(input: &mut &[u8]) -> Result<Self, Error> {
        let (value, tail) = Self::read(input)?;
        *input = tail;
        Ok(value)
    }

    pub fn decode(buf: &[u8]) -> Result<(Self, NonZero<usize>), Error> {
        let (value, tail) = Self::read(buf)?;
        let extra = buf.len() - 1 - tail.len();
        Ok((value, NonZero::<usize>::MIN.saturating_add(extra)))
    }

    fn read(input: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (&byte, mut tail) = input.split_first().ok_or(Error::NeedMore)?;
        let first = (byte & Self::MAX_PREFIX as u8) as u64;
        if first < Self::MAX_PREFIX {
            return Ok((Self(first), tail));
        }

        let mut number = Continuation::new(Self::MAX_PREFIX);
        loop {
            let (&byte, next) = tail.split_first().ok_or(Error::NeedMore)?;
            if let ControlFlow::Break(value) = number.try_push(byte)? {
                return Ok((Self(value), next));
            }
            tail = next;
        }
    }
}

impl<const BITS: u8> From<PrefixedInt<BITS>> for u64
where
    PrefixedInt<BITS>: Width,
{
    fn from(value: PrefixedInt<BITS>) -> Self {
        value.get()
    }
}
