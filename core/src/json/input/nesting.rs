use std::num::NonZero;

use crate::json::{
    Error, Result,
    bytes::sealed::escape,
    input::{self, is_delimiter, is_whitespace},
    parsing::Depth,
    source::{
        atom::Atom,
        string::{Admitted, Checked, String},
    },
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    ObjectOpen,
    ObjectKey,
    ObjectColon,
    ObjectValue,
    ObjectNext,
    ArrayOpen,
    ArrayValue,
    ArrayNext,
}

/// Suspended parents resume after a value. One bit distinguishes object from array.
#[derive(Clone, Copy)]
pub(in crate::json) struct Nesting<const UTF8: bool = true> {
    parents: u128,
    phase: Phase,
    depth: u8,
    limit: NonZero<u8>,
    mode: Mode<UTF8>,
}

#[derive(Clone, Copy)]
enum Mode<const UTF8: bool> {
    Structural,
    String(String<Checked<UTF8>>),
    Atom(Atom),
    Admitted { quoted: bool, escaped: bool },
}

impl<const UTF8: bool> Nesting<UTF8> {
    /// Validates a run that leaves the current grammar state unchanged.
    pub(in crate::json) fn skip<'a>(&self, chunk: &'a [u8]) -> &'a [u8] {
        match &self.mode {
            Mode::String(string) => string.skip(chunk),
            Mode::Structural => input::leading(chunk),
            Mode::Atom(_) => &chunk[..0],
            Mode::Admitted { quoted, escaped } => {
                if *escaped {
                    return &chunk[..0];
                }
                if *quoted {
                    return escape::split_plain::<Admitted>(chunk).0;
                }
                let plain = chunk
                    .iter()
                    .take_while(|byte| !matches!(byte, b'"' | b'{' | b'[' | b'}' | b']'))
                    .count();
                &chunk[..plain]
            }
        }
    }

    /// Returns the consumed length when this chunk closes the compound.
    pub(in crate::json) fn finish_in(&mut self, bytes: &[u8]) -> Result<Option<usize>> {
        let mut rest = bytes;
        while let Some([byte, tail @ ..]) = rest.get(self.skip(rest).len()..) {
            if self.step(*byte)? {
                return Ok(Some(bytes.len() - tail.len()));
            }
            rest = tail;
        }
        Ok(None)
    }

    pub(in crate::json) fn start(open: u8) -> Result<Self> {
        Self::start_depth(open, Depth::ROOT)
    }

    pub(in crate::json) fn start_depth(open: u8, depth: Depth) -> Result<Self> {
        let limit = depth.nonzero()?;
        let phase = match open {
            b'{' => Phase::ObjectOpen,
            b'[' => Phase::ArrayOpen,
            _ => return Err(Error::Invalid),
        };
        Ok(Self {
            parents: 0,
            phase,
            depth: 1,
            limit,
            mode: Mode::Structural,
        })
    }

    /// The enclosing immutable input owns a complete, previously checked compound.
    pub(in crate::json) fn admitted() -> Self {
        Self {
            parents: 0,
            phase: Phase::ArrayOpen,
            depth: 1,
            limit: NonZero::<u8>::MIN.saturating_add((input::MAX_DEPTH - 1) as u8),
            mode: Mode::Admitted {
                quoted: false,
                escaped: false,
            },
        }
    }

    /// Validates the next transition once, then commits its established grammar proof.
    /// Invalid input and depth overflow leave the tracker unchanged.
    pub(in crate::json) fn step(&mut self, byte: u8) -> Result<bool> {
        match self.mode {
            Mode::Admitted {
                ref mut quoted,
                ref mut escaped,
            } => {
                if *escaped {
                    *escaped = false;
                } else if *quoted {
                    match byte {
                        b'\\' => *escaped = true,
                        b'"' => *quoted = false,
                        _ => {}
                    }
                } else {
                    match byte {
                        b'"' => *quoted = true,
                        b'{' | b'[' => self.depth += 1,
                        b'}' | b']' => self.depth -= 1,
                        _ => {}
                    }
                }
                return Ok(self.depth == 0);
            }
            _ if self.depth == 0 => return Err(Error::Invalid),
            Mode::String(mut string) => {
                self.mode = if string.step(byte)?.is_none() {
                    Mode::Structural
                } else {
                    Mode::String(string)
                };
            }
            Mode::Atom(atom) => {
                if !is_delimiter(byte) {
                    self.mode = Mode::Atom(atom.step(byte)?);
                } else {
                    atom.finish::<()>()?;
                    self.transition(byte)?;
                }
            }
            Mode::Structural => self.transition(byte)?,
        }
        Ok(self.depth == 0)
    }

    fn transition(&mut self, byte: u8) -> Result<()> {
        self.mode = match (self.phase, byte) {
            (_, byte) if is_whitespace(byte) => Mode::Structural,
            (Phase::ObjectOpen | Phase::ObjectNext, b'}')
            | (Phase::ArrayOpen | Phase::ArrayNext, b']') => {
                self.depth -= 1;
                self.phase = if self.parents & 1 != 0 {
                    Phase::ObjectNext
                } else {
                    Phase::ArrayNext
                };
                self.parents >>= 1;
                Mode::Structural
            }
            (Phase::ObjectOpen | Phase::ObjectKey, b'"') => {
                self.phase = Phase::ObjectColon;
                Mode::String(String::new())
            }
            (Phase::ObjectColon, b':') => {
                self.phase = Phase::ObjectValue;
                Mode::Structural
            }
            (Phase::ObjectNext, b',') => {
                self.phase = Phase::ObjectKey;
                Mode::Structural
            }
            (Phase::ArrayNext, b',') => {
                self.phase = Phase::ArrayValue;
                Mode::Structural
            }
            (Phase::ObjectValue | Phase::ArrayOpen | Phase::ArrayValue, b'{' | b'[') => {
                if self.depth == self.limit.get() {
                    return Err(Error::Depth);
                }
                self.parents = (self.parents << 1) | u128::from(self.phase == Phase::ObjectValue);
                self.depth += 1;
                self.phase = if byte == b'{' {
                    Phase::ObjectOpen
                } else {
                    Phase::ArrayOpen
                };
                Mode::Structural
            }
            (Phase::ObjectValue | Phase::ArrayOpen | Phase::ArrayValue, _) => {
                let mode = if byte == b'"' {
                    Mode::String(String::new())
                } else {
                    Mode::Atom(Atom::new(byte, false)?)
                };
                self.phase = if self.phase == Phase::ObjectValue {
                    Phase::ObjectNext
                } else {
                    Phase::ArrayNext
                };
                mode
            }
            _ => return Err(Error::Invalid),
        };
        Ok(())
    }
}
