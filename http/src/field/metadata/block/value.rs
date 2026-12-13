use core::convert::Infallible;

use o3::buffer::write;

use crate::field::metadata::{block, map::record};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Empty,
    Text,
    Whitespace,
    Invalid,
}

/// Constant-space validation of a decoded compressed field value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Value(State);

impl Value {
    const BAD: u8 = 1;
    const LEAD: u8 = 2;
    const TRAIL: u8 = 4;

    const fn classify(byte: u8) -> u8 {
        if !crate::field::Error::is_text(byte) {
            Self::BAD
        } else if matches!(byte, b' ' | b'\t') {
            Self::LEAD | Self::TRAIL
        } else {
            0
        }
    }

    pub(in crate::field::metadata) const fn pair(first: u8, last: u8, count: u8) -> u8 {
        let flags = Self::classify(first);
        if count == 2 {
            (flags & !Self::TRAIL) | (Self::classify(last) & !Self::LEAD)
        } else {
            flags
        }
    }

    pub const fn new() -> Self {
        Self(State::Empty)
    }

    pub const fn push(&mut self, byte: u8) {
        self.apply(Self::classify(byte));
    }

    pub(in crate::field::metadata) const fn apply(&mut self, flags: u8) {
        self.0 = if matches!(self.0, State::Invalid)
            || flags & Self::BAD != 0
            || matches!(self.0, State::Empty) && flags & Self::LEAD != 0
        {
            State::Invalid
        } else if flags & Self::TRAIL != 0 {
            State::Whitespace
        } else {
            State::Text
        };
    }

    pub const fn is_valid(self) -> bool {
        matches!(self.0, State::Empty | State::Text)
    }

    pub const fn finish(self) -> block::Validation {
        if self.is_valid() {
            block::Validation::Valid
        } else {
            block::Validation::Malformed
        }
    }

    pub fn from_span(value: record::Span<'_>) -> Self {
        let mut scan = Self::new();
        let (first, second) = value.parts();
        scan.run(first);
        scan.run(second);
        scan
    }

    fn run(&mut self, bytes: &[u8]) {
        let (Some(&first), Some(&last)) = (bytes.first(), bytes.last()) else {
            return;
        };
        let text = bytes.iter().fold(true, |text, &byte| {
            text & crate::field::Error::is_text(byte)
        });
        let led = matches!(self.0, State::Empty) & matches!(first, b' ' | b'\t');
        self.0 = match (self.0, text & !led, last) {
            (State::Invalid, ..) | (_, false, _) => State::Invalid,
            (_, true, b' ' | b'\t') => State::Whitespace,
            (_, true, _) => State::Text,
        };
    }
}

impl<'a> Extend<&'a u8> for Value {
    fn extend<I: IntoIterator<Item = &'a u8>>(&mut self, bytes: I) {
        for &byte in bytes {
            self.push(byte);
        }
    }
}

impl Default for Value {
    fn default() -> Self {
        Self::new()
    }
}

impl write::Sink for Value {
    type Error = Infallible;

    fn write_byte(&mut self, byte: u8) -> Result<(), Self::Error> {
        self.push(byte);
        Ok(())
    }

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.run(bytes);
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        for bytes in slices {
            self.run(bytes);
        }
        Ok(())
    }
}

const _: () = assert!(size_of::<Value>() == 1);
