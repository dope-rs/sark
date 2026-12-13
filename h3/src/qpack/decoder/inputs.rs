use std::{marker, num::NonZero, ops::ControlFlow};

use sark_core::http::field::metadata::integer;

use crate::{
    qpack::{
        self, Literal,
        decoder::{Error, ingress, lines},
        literal,
    },
    sources,
};

pub(crate) trait Input<'a> {
    type Source: crate::Source + ?Sized + 'a;

    fn remaining(&self) -> usize;
    fn advance(&mut self, bytes: usize);
    fn octet(&mut self) -> Option<u8>;
    fn span(&mut self, len: usize) -> Option<literal::LiteralBytes<'a, Self::Source>>;

    fn first_byte(&mut self) -> Result<u8, Error> {
        let len = self.remaining();
        self.octet().ok_or(Error::Incomplete { available: len })
    }

    fn prefixed<const BITS: u8>(&mut self, first: u8) -> Result<integer::PrefixedInt<BITS>, Error>
    where
        integer::PrefixedInt<BITS>: integer::Width,
    {
        let max = <integer::PrefixedInt<BITS> as integer::Width>::MAX_PREFIX;
        let prefix = u64::from(first & max as u8);
        if prefix < max {
            return Ok(integer::PrefixedInt::new(prefix));
        }

        let len = self.remaining() + 1;
        let mut number = integer::Continuation::new(max);
        while let Some(byte) = self.octet() {
            let next = number.try_push(byte).map_err(|cause| Error::Integer {
                prefix: BITS,
                available: len,
                cause,
            })?;
            if let ControlFlow::Break(value) = next {
                return Ok(integer::PrefixedInt::new(value));
            }
        }
        Err(Error::Incomplete { available: len })
    }

    fn literal<const BITS: u8>(&mut self, first: u8) -> Result<Literal<'a, Self::Source>, Error>
    where
        integer::PrefixedInt<BITS>: literal::Prefix,
    {
        let encoded = self.prefixed::<BITS>(first)?.get();
        let left = self.remaining();
        let bytes = usize::try_from(encoded)
            .ok()
            .and_then(|len| self.span(len))
            .ok_or(Error::LiteralLength {
                encoded,
                available: left,
            })?;
        Ok(Literal::new::<BITS>(first, bytes))
    }

    fn value(&mut self) -> Result<Literal<'a, Self::Source>, Error> {
        let first = self.first_byte()?;
        self.literal::<7>(first)
    }
}

pub(crate) struct Prefix {
    requirement: qpack::Requirement,
    value: u64,
    delta: Option<qpack::DeltaSign>,
    width: u8,
}

impl Prefix {
    pub(super) fn prepare<'a, I: Input<'a>>(
        mut input: I,
        inserts: u64,
        max: u64,
        retained: &mut Option<Self>,
    ) -> Result<DecodePlan<I>, Error> {
        let fresh;
        let prefix = match retained.as_ref() {
            Some(prefix) => {
                input.advance(usize::from(prefix.width));
                prefix
            }
            None => {
                fresh = Self::read(&mut input, inserts, max)?;
                &fresh
            }
        };
        let required = prefix.requirement;
        let mut value = prefix.value;
        if let Some(sign) = prefix.delta {
            let base = match required {
                qpack::Requirement::Dynamic(required) if !required.is_received(inserts) => {
                    Err(Error::Blocked { required })
                }
                required => Self::base(required.count(), value, sign),
            };
            if let qpack::Requirement::Dynamic(_) = required {
                let (value, delta) = match base {
                    Ok(base) => (base, None),
                    Err(_) => (value, Some(sign)),
                };
                *retained = Some(Self {
                    requirement: required,
                    value,
                    delta,
                    width: prefix.width,
                });
            }
            value = base?;
        }
        Ok(DecodePlan {
            input,
            requirement: required,
            base: value,
        })
    }

    fn read<'a>(input: &mut impl Input<'a>, inserts: u64, max: u64) -> Result<Self, Error> {
        let start = input.remaining();
        let first = input.first_byte()?;
        let encoded = input.prefixed::<8>(first)?;
        let required = Self::required(encoded.get(), inserts, max)?;
        let first = input.first_byte()?;
        let sign = if first & 0x80 != 0 {
            qpack::DeltaSign::Negative
        } else {
            qpack::DeltaSign::Positive
        };
        let delta = input.prefixed::<7>(first)?;
        Ok(Self {
            requirement: required,
            value: delta.get(),
            delta: Some(sign),
            width: (start - input.remaining()) as u8,
        })
    }

    fn required(encoded: u64, inserts: u64, max: u64) -> Result<qpack::Requirement, Error> {
        if encoded == 0 {
            return Ok(qpack::Requirement::Static);
        }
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
        Ok(qpack::Requirement::Dynamic(qpack::Reference::from_count(
            required,
        )))
    }

    fn base(required: u64, delta: u64, sign: qpack::DeltaSign) -> Result<u64, Error> {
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

pub(crate) struct DecodePlan<I> {
    input: I,
    requirement: qpack::Requirement,
    base: u64,
}

impl<I> DecodePlan<I> {
    pub(crate) const fn requirement(&self) -> qpack::Requirement {
        self.requirement
    }

    pub(super) fn decode<'a>(
        self,
        encoder: &ingress::State,
        output: impl lines::Sink,
    ) -> Result<(), Error>
    where
        I: Input<'a>,
    {
        match self.requirement {
            qpack::Requirement::Static => {
                lines::decode(self.input, self.base, output, lines::Static)
            }
            qpack::Requirement::Dynamic(count) => lines::decode(
                self.input,
                self.base,
                output,
                lines::Dynamic::new(&encoder.table(), count),
            ),
        }
    }
}

pub(crate) struct Segmented<'a, S: crate::Source + ?Sized> {
    cursor: sources::Cursor<'a, S::Chunks<'a>>,
    source: marker::PhantomData<&'a S>,
}

impl<'a, S: crate::Source + ?Sized> Segmented<'a, S> {
    pub(crate) fn new(source: &'a S) -> Self {
        Self {
            cursor: source.cursor(),
            source: marker::PhantomData,
        }
    }
}

impl<'a, S: crate::Source + ?Sized> Input<'a> for Segmented<'a, S> {
    type Source = S;

    fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    fn advance(&mut self, bytes: usize) {
        self.cursor.advance(bytes);
    }

    fn octet(&mut self) -> Option<u8> {
        self.cursor.octet()
    }

    fn span(&mut self, len: usize) -> Option<literal::LiteralBytes<'a, Self::Source>> {
        self.cursor.take(len).map(literal::LiteralBytes::Cursor)
    }
}

impl<'a> Input<'a> for &'a [u8] {
    type Source = [u8];

    fn remaining(&self) -> usize {
        self.len()
    }

    fn advance(&mut self, bytes: usize) {
        *self = &self[bytes..];
    }

    fn octet(&mut self) -> Option<u8> {
        let (&first, tail) = self.split_first()?;
        *self = tail;
        Some(first)
    }

    fn span(&mut self, len: usize) -> Option<literal::LiteralBytes<'a, Self::Source>> {
        let (bytes, tail) = self.split_at_checked(len)?;
        *self = tail;
        Some(literal::LiteralBytes::Borrowed(bytes))
    }
}
