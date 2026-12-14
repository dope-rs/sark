use std::{num::NonZero, ops::ControlFlow};

use sark_core::http::{
    field::metadata::{integer, map::record},
    payload::compress::dynamic::ENTRY_OVERHEAD,
};

use crate::{
    qpack::{
        self, Literal,
        decoder::{Error, ingress},
        dynamics, literal, statics,
    },
    sources,
};

pub(crate) trait Input {
    type Bytes: literal::Bytes;

    fn width(&self, start: usize) -> u8;
    fn resume(&mut self, width: u8) -> Result<(), Error>;
    fn lead(&mut self) -> Option<(u8, usize)>;
    fn span(&mut self, len: Option<usize>) -> (Option<Self::Bytes>, usize);

    fn bounded(&self, _: usize) -> Option<Slice<'_, false>> {
        None
    }

    fn first_byte(&mut self) -> Result<(u8, usize), Error> {
        self.lead().ok_or(Error::Incomplete { available: 0 })
    }

    fn prefixed<const BITS: u8>(&mut self, (first, len): (u8, usize)) -> Result<u64, Error>
    where
        integer::PrefixedInt<BITS>: integer::Width,
    {
        let max = <integer::PrefixedInt<BITS> as integer::Width>::MAX_PREFIX;
        let prefix = u64::from(first & max as u8);
        if prefix < max {
            return Ok(prefix);
        }
        let next = self
            .continuation(&mut integer::Continuation::new(max))
            .map_err(|cause| Error::Integer {
                prefix: BITS,
                available: len,
                cause,
            })?;
        match next {
            ControlFlow::Break(value) => Ok(value),
            ControlFlow::Continue(()) => Err(Error::Incomplete { available: len }),
        }
    }

    fn continuation(
        &mut self,
        number: &mut integer::Continuation,
    ) -> Result<ControlFlow<u64>, integer::Overflow>;

    fn literal<const BITS: u8>(&mut self, first: (u8, usize)) -> Result<Literal<Self::Bytes>, Error>
    where
        integer::PrefixedInt<BITS>: literal::Prefix,
    {
        let encoded = self.prefixed::<BITS>(first)?;
        let (bytes, left) = self.span(usize::try_from(encoded).ok());
        let bytes = bytes.ok_or(Error::LiteralLength {
            encoded,
            available: left,
        })?;
        Ok(Literal::new::<BITS>(first.0, bytes))
    }

    fn value(&mut self) -> Result<Literal<Self::Bytes>, Error> {
        let first = self.first_byte()?;
        self.literal::<7>(first)
    }
}

pub(crate) struct Prefix {
    required: qpack::Reference,
    value: u64,
    delta: Option<qpack::DeltaSign>,
    width: u8,
}

pub(crate) struct Dynamic<'a> {
    pub(super) table: dynamics::View<'a>,
    pub(crate) required: qpack::Reference,
    pub(super) base: u64,
}

impl Prefix {
    fn start(input: &mut impl Input) -> Result<Option<(u64, usize)>, Error> {
        let first = input.first_byte()?;
        let encoded = input.prefixed::<8>(first)?;
        if encoded != 0 {
            return Ok(Some((encoded, first.1)));
        }
        let (delta, sign) = Self::delta(input)?;
        Self::base(qpack::Requirement::Static, delta, sign)?;
        Ok(None)
    }

    pub(crate) fn prepare<'a>(
        input: &mut impl Input,
        encoder: &'a ingress::State,
        retained: &mut Option<Self>,
    ) -> Result<Option<Dynamic<'a>>, Error> {
        let table;
        let prefix = match retained {
            Some(prefix) => {
                input.resume(prefix.width)?;
                table = encoder.table();
                prefix
            }
            None => {
                let Some((encoded, start)) = Self::start(input)? else {
                    return Ok(None);
                };
                table = encoder.table();
                let required = Self::required(encoded, table.insert_count(), table.max_entries())?;
                let (value, sign) = Self::delta(input)?;
                retained.insert(Self {
                    required,
                    value,
                    delta: Some(sign),
                    width: input.width(start),
                })
            }
        };
        let required = prefix.required;
        if let Some(sign) = prefix.delta {
            if !required.is_received(table.insert_count()) {
                return Err(Error::Blocked { required });
            }
            prefix.value = Self::base(qpack::Requirement::Dynamic(required), prefix.value, sign)?;
            prefix.delta = None;
        }
        Ok(Some(Dynamic {
            table,
            required,
            base: prefix.value,
        }))
    }

    fn delta(input: &mut impl Input) -> Result<(u64, qpack::DeltaSign), Error> {
        let first = input.first_byte()?;
        let sign = if first.0 & 0x80 != 0 {
            qpack::DeltaSign::Negative
        } else {
            qpack::DeltaSign::Positive
        };
        Ok((input.prefixed::<7>(first)?, sign))
    }

    fn required(encoded: u64, inserts: u64, max: u64) -> Result<qpack::Reference, Error> {
        let error = || Error::Required {
            encoded,
            inserted: inserts,
            maximum: max,
        };
        let range = max.checked_mul(2).ok_or_else(error)?;
        if encoded > range {
            return Err(error());
        }
        let upper = inserts.checked_add(max).ok_or_else(error)?;
        let wrapped = (upper / range) * range;
        let mut required = wrapped
            .checked_add(encoded)
            .and_then(|value| value.checked_sub(1))
            .ok_or_else(error)?;
        if required > upper {
            if required <= range {
                return Err(error());
            }
            required -= range;
        }
        let required = NonZero::new(required).ok_or_else(error)?;
        Ok(qpack::Reference::from_count(required))
    }

    fn base(count: qpack::Requirement, delta: u64, sign: qpack::DeltaSign) -> Result<u64, Error> {
        let required = count.count();
        let error = Error::Base {
            required,
            delta,
            sign,
        };
        match sign {
            qpack::DeltaSign::Negative => required
                .checked_sub(delta)
                .and_then(|value| value.checked_sub(1))
                .ok_or(error),
            qpack::DeltaSign::Positive => required.checked_add(delta).ok_or(error),
        }
    }
}

impl<'a, I: sources::Chunks<'a>> Input for sources::Cursor<'a, I> {
    type Bytes = sources::Span<'a, I>;

    fn width(&self, start: usize) -> u8 {
        (start - self.remaining()) as u8
    }

    fn resume(&mut self, width: u8) -> Result<(), Error> {
        let len = self.remaining();
        let width = usize::from(width);
        if self.advance(width) != width {
            return Err(Error::Incomplete { available: len });
        }
        Ok(())
    }

    fn lead(&mut self) -> Option<(u8, usize)> {
        let len = self.remaining();
        Some((self.octet()?, len))
    }

    fn continuation(
        &mut self,
        number: &mut integer::Continuation,
    ) -> Result<ControlFlow<u64>, integer::Overflow> {
        while let Some(byte) = self.octet() {
            let next = number.try_push(byte)?;
            if next.is_break() {
                return Ok(next);
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn span(&mut self, len: Option<usize>) -> (Option<Self::Bytes>, usize) {
        let left = self.remaining();
        (len.and_then(|n| self.take(n)), left)
    }
}

pub(crate) struct Slice<'a, const TRACK: bool>(&'a [u8]);

impl<'a> Slice<'a, true> {
    pub(crate) fn tracked(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }
}

impl<const TRACK: bool> literal::Bytes for Slice<'_, TRACK> {
    const TRACK: bool = TRACK;

    fn plain(&self) -> Option<record::Span<'_>> {
        Some(record::Span::from_slice(self.0))
    }

    fn direct(&self) -> Option<&[u8]> {
        Some(self.0)
    }

    fn parts(&self) -> (usize, impl Iterator<Item = &[u8]>) {
        (self.0.len(), [self.0].into_iter())
    }
}

impl<const TRACK: bool> Input for Slice<'_, TRACK> {
    type Bytes = Self;

    fn bounded(&self, limit: usize) -> Option<Slice<'_, false>> {
        const WORST: usize = ENTRY_OVERHEAD + statics::Table::MAX_BYTES;
        const { assert!(statics::Table::MAX_BYTES >= 2) }
        (self.0.len() <= limit.min(u32::MAX as usize) / WORST).then_some(Slice(self.0))
    }

    fn width(&self, start: usize) -> u8 {
        (start - self.0.len()) as u8
    }

    fn resume(&mut self, width: u8) -> Result<(), Error> {
        let len = self.0.len();
        self.0
            .split_off(..usize::from(width))
            .ok_or(Error::Incomplete { available: len })?;
        Ok(())
    }

    fn lead(&mut self) -> Option<(u8, usize)> {
        let len = self.0.len();
        Some((*self.0.split_off_first()?, len))
    }

    fn continuation(
        &mut self,
        number: &mut integer::Continuation,
    ) -> Result<ControlFlow<u64>, integer::Overflow> {
        number.try_feed(&mut self.0)
    }

    fn span(&mut self, len: Option<usize>) -> (Option<Self::Bytes>, usize) {
        let left = self.0.len();
        (len.and_then(|n| self.0.split_off(..n)).map(Self), left)
    }
}
