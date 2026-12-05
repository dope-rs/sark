use std::{mem, num::NonZero, ops::ControlFlow, task::Poll};

use crate::{
    Error, Nesting,
    input::Taken,
    segment::{
        self, Atom, Capture, Cursor, Document, Order, Projection, Release, State, ValueKind,
        input::Input, is_delimiter, state::Name,
    },
    source::string,
};

pub(in crate::segment) struct Scanning<'d> {
    pub(in crate::segment) input: Input<'d>,
    pub(in crate::segment) cursor: Cursor,
    pub(in crate::segment) state: State,
    pub(in crate::segment) selection: segment::raw::Table<'d>,
    pub(in crate::segment) stream: super::Stream,
}

impl<'d> Scanning<'d> {
    pub(super) fn skip(&mut self, budget: usize) -> usize {
        let Some(chunk) = self.cursor.chunk(&self.input) else {
            return 0;
        };
        let full = chunk.bytes();
        let skipped = self.state.skip(&full[..full.len().min(budget)]);
        let consumed = skipped.len();
        if consumed != 0 {
            self.cursor.advance(chunk.advance(skipped));
        }
        consumed
    }

    pub(super) fn transition(&mut self, budget: &mut usize) -> crate::Result<()> {
        let before = self.cursor.absolute;
        let state = mem::replace(&mut self.state, State::Done);
        if let State::Select(name) = state {
            self.state = name.step(
                &self.input,
                self.selection.fields,
                self.selection.order,
                &mut self.selection.next,
                budget,
            )?;
            return Ok(());
        }
        self.state = match state {
            State::Leading => {
                if self.cursor.take(&self.input, b'{') == Taken::No {
                    return Err(Error::Invalid);
                }
                State::NameOrEnd
            }
            State::NameOrEnd => {
                if self.cursor.take(&self.input, b'}') == Taken::Yes {
                    if matches!(self.selection.order, Order::Ordered)
                        && self.selection.next != self.selection.fields.len()
                    {
                        return Err(Error::Invalid);
                    }
                    State::Trailing
                } else if self.selection.comma {
                    if self.cursor.take(&self.input, b',') == Taken::No {
                        return Err(Error::Invalid);
                    }
                    State::NameStart
                } else {
                    if self.cursor.take(&self.input, b'"') == Taken::No {
                        return Err(Error::Invalid);
                    }
                    State::Name {
                        start: self.cursor.absolute,
                        string: string::Scan::new(self.input.is_admitted()),
                    }
                }
            }
            State::NameStart => {
                if self.cursor.take(&self.input, b'"') == Taken::No {
                    return Err(Error::Invalid);
                }
                State::Name {
                    start: self.cursor.absolute,
                    string: string::Scan::new(self.input.is_admitted()),
                }
            }
            State::Name { start, mut string } => {
                let (byte, advance) = self.cursor.read(&self.input).ok_or(Error::Invalid)?;
                self.cursor.advance(advance);
                if string.step(byte)?.is_none() {
                    State::Colon {
                        name: start..self.cursor.absolute - 1,
                        escaped: string.removed() != 0,
                    }
                } else {
                    State::Name { start, string }
                }
            }
            State::Colon { name, escaped } => {
                if self.cursor.take(&self.input, b':') == Taken::No {
                    return Err(Error::Invalid);
                }
                let field = match self.selection.order {
                    Order::Unordered => 0,
                    Order::Ordered => self.selection.next,
                };
                let cursor = Cursor::at(&self.input, name.start).ok_or(Error::Invalid)?;
                State::Select(Name::new(cursor, name.end, escaped, field))
            }
            State::ValueStart {
                field,
                projection: mode,
            } => {
                let (byte, advance) = self.cursor.read(&self.input).ok_or(Error::Invalid)?;
                let field = field.filter(|&index| {
                    !self
                        .selection
                        .values
                        .get(index)
                        .is_some_and(Option::is_some)
                });
                let mode = if mode == Projection::Frame && byte != b'"' {
                    Projection::Scalar
                } else {
                    mode
                };
                let capture = Capture::new(field, mode, &self.cursor);
                match byte {
                    b'"' => {
                        self.cursor.advance(advance);
                        State::String {
                            capture,
                            string: string::Scan::new(self.input.is_admitted()),
                        }
                    }
                    b'{' | b'[' => {
                        self.cursor.advance(advance);
                        let nesting = if self.input.is_admitted() {
                            Nesting::admitted()
                        } else {
                            Nesting::start(byte)?
                        };
                        State::Compound { capture, nesting }
                    }
                    _ => State::Atom {
                        capture,
                        atom: Atom::new(byte, field.is_some())?,
                    },
                }
            }
            State::String {
                capture,
                mut string,
            } => {
                let (byte, advance) = self.cursor.read(&self.input).ok_or(Error::Invalid)?;
                self.cursor.advance(advance);
                if string.step(byte)?.is_none() {
                    self.selection.finish(
                        capture,
                        self.cursor.absolute,
                        ValueKind::String {
                            escapes: string.removed(),
                        },
                    );
                    State::NameOrEnd
                } else {
                    State::String { capture, string }
                }
            }
            State::Compound {
                capture,
                mut nesting,
            } => {
                let (byte, advance) = self.cursor.read(&self.input).ok_or(Error::Invalid)?;
                self.cursor.advance(advance);
                if nesting.step(byte)? {
                    self.selection
                        .finish(capture, self.cursor.absolute, ValueKind::Compound);
                    State::NameOrEnd
                } else {
                    State::Compound { capture, nesting }
                }
            }
            State::Atom { capture, atom } => match self.cursor.read(&self.input) {
                Some((byte, advance)) if !is_delimiter(byte) => {
                    self.cursor.advance(advance);
                    State::Atom {
                        capture,
                        atom: atom.step(byte)?,
                    }
                }
                None | Some(_) => {
                    let kind = atom.finish()?;
                    self.selection.finish(capture, self.cursor.absolute, kind);
                    State::NameOrEnd
                }
            },
            State::Trailing => {
                if self.cursor.absolute == self.input.len() {
                    State::Done
                } else {
                    return Err(Error::Invalid);
                }
            }
            State::Select(name) => State::Select(name),
            State::Done => State::Done,
        };
        *budget -= (self.cursor.absolute - before).max(1);
        Ok(())
    }
}

impl<'d> Scanning<'d> {
    pub(in crate::segment) fn release(self) -> Release<'d> {
        Document::new(self.input, self.selection.values).release()
    }

    pub(in crate::segment) fn step<E, W>(
        &mut self,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
    ) -> crate::Result<Poll<(ControlFlow<E, W>, usize)>> {
        let mut left = budget.get();
        while left != 0 {
            let pin = self.state.pin(self.cursor.absolute);
            let end = self.cursor.segment;
            if self
                .stream
                .reap(&mut self.input, &self.selection.values, end, pin, &mut left)
                .is_pending()
            {
                break;
            }
            if self.state.is_done() {
                return Ok(Poll::Ready((boundary, left)));
            }
            if boundary.is_continue()
                && self.cursor.absolute == self.input.len()
                && self.state.can_wait()
            {
                return Ok(Poll::Ready((boundary, left)));
            }
            if left == 0 {
                break;
            }
            let skipped = self.skip(left);
            if skipped != 0 {
                left -= skipped;
            } else {
                self.transition(&mut left)?;
            }
        }
        Ok(Poll::Pending)
    }
}
