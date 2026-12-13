use std::{mem, num::NonZero, ops::ControlFlow, task::Poll};

use crate::json::{
    Error, Result,
    input::{Nesting, is_delimiter},
    parsing::Depth,
    segment::{
        Atom, Capture, Cursor, Document, Field, Layout, Names, Order, Release, State, ValueKind,
        input::Input, sealed::Selection, state::name::Name,
    },
    source::string,
};

pub(in crate::json::segment) struct Scanning<'d, F: Layout> {
    pub(in crate::json::segment) input: Input<'d>,
    pub(in crate::json::segment) cursor: Cursor,
    pub(in crate::json::segment) object: Object<'d, F>,
    pub(in crate::json::segment) stream: super::Stream,
}

pub(in crate::json::segment) struct Object<'d, F: Layout> {
    pub(in crate::json::segment) state: State<'d>,
    pub(in crate::json::segment) selection: Selection<F>,
}

impl<'d, F: Layout> Object<'d, F> {
    pub(in crate::json::segment) fn advance<const ROW: bool>(
        phase: &mut State<'d>,
        table: &mut Selection<F>,
        schema: &'d Names<[Field<'d>]>,
        input: &Input<'_>,
        cursor: &mut Cursor,
        origin: &Cursor,
        left: &mut usize,
    ) -> Result<()> {
        let next = if let Some(chunk) = cursor.chunk(input) {
            let bytes = chunk.bytes();
            let skipped = phase.skip(&bytes[..bytes.len().min(*left)], schema.first.as_ref());
            if !skipped.is_empty() {
                cursor.advance(chunk.advance(skipped));
                *left -= skipped.len();
                return Ok(());
            }
            chunk.read()
        } else {
            None
        };
        *left -= 1;
        let (byte, advance) = next.unzip();
        let offset = cursor.absolute - origin.absolute;
        let state = mem::replace(phase, State::Done);
        *phase = match (state, byte) {
            (State::Leading, Some(b'{')) => State::NameOrEnd,
            (State::NameOrEnd, Some(b'}')) => {
                if matches!(schema.order, Order::Ordered) && table.next != schema.fields.len() {
                    return Err(Error::Invalid);
                }
                State::Trailing
            }
            (State::NameOrEnd, Some(byte)) if table.comma => {
                if byte != b',' {
                    return Err(Error::Invalid);
                }
                State::NameStart
            }
            (State::NameOrEnd | State::NameStart, Some(b'"')) => {
                State::Name(Name::new(schema, table.next, input.is_admitted()))
            }
            (State::Name(mut name), Some(byte)) => {
                if name.step(byte, schema.first.as_ref())? {
                    State::Colon(name.selected())
                } else {
                    State::Name(name)
                }
            }
            (State::Colon(field), Some(b':')) => {
                if matches!(schema.order, Order::Ordered) {
                    if field.is_some() {
                        table.next += 1;
                    } else if ROW && !input.is_admitted() {
                        table.next = usize::MAX;
                    } else {
                        return Err(Error::Invalid);
                    }
                }
                State::ValueStart(field)
            }
            (State::ValueStart(field), Some(byte)) => {
                let mode = F::select(&mut table.values, field);
                let capture = Capture::new::<ROW>(mode, byte, *cursor, origin);
                match byte {
                    b'"' => State::String {
                        capture,
                        string: string::Scan::new(input.is_admitted()),
                    },
                    b'{' | b'[' => {
                        let nesting = if input.is_admitted() {
                            Nesting::admitted()
                        } else if ROW {
                            Nesting::start_depth(byte, Depth::ROOT.child()?)?
                        } else {
                            Nesting::start(byte)?
                        };
                        State::Compound { capture, nesting }
                    }
                    _ => State::Atom {
                        capture,
                        atom: Atom::new(byte, mode.is_some())?,
                    },
                }
            }
            (
                State::String {
                    capture,
                    mut string,
                },
                Some(byte),
            ) => {
                if string.step(byte)?.is_none() {
                    table.finish(
                        capture,
                        offset + 1,
                        ValueKind::String {
                            escapes: string.removed(),
                        },
                    );
                    State::NameOrEnd
                } else {
                    State::String { capture, string }
                }
            }
            (
                State::Compound {
                    capture,
                    mut nesting,
                },
                Some(byte),
            ) => {
                if nesting.step(byte)? {
                    table.finish(
                        capture,
                        offset + 1,
                        ValueKind::Compound(cursor.segment.relative(origin.segment)),
                    );
                    State::NameOrEnd
                } else {
                    State::Compound { capture, nesting }
                }
            }
            (State::Atom { capture, atom }, Some(byte)) if !is_delimiter(byte) => State::Atom {
                capture,
                atom: atom.step(byte)?,
            },
            (State::Atom { capture, atom }, _) => {
                table.finish(capture, offset, atom.finish()?);
                *phase = State::NameOrEnd;
                return Ok(());
            }
            (State::Trailing, None) if cursor.absolute == input.len() => State::Done,
            _ => return Err(Error::Invalid),
        };
        if let Some(advance) = advance {
            cursor.advance(advance);
        }
        Ok(())
    }
}

impl<'d, F: Layout> Scanning<'d, F> {
    pub(in crate::json::segment) fn release(&mut self) -> Release<'d, F> {
        Document::new(
            mem::replace(&mut self.input, Input::empty()),
            F::take(&mut self.object.selection.values),
        )
        .release()
    }

    pub(in crate::json::segment) fn step<E, W>(
        &mut self,
        schema: &'d Names<[Field<'d>]>,
        budget: NonZero<usize>,
        boundary: ControlFlow<E, W>,
    ) -> Result<Poll<(ControlFlow<E, W>, usize)>> {
        let mut left = budget.get();
        while left != 0 {
            let pin = self.object.state.pin(self.cursor.absolute);
            let end = self.cursor.segment;
            let (rows, retained) = F::view(&self.object.selection.values);
            if self
                .stream
                .reap(&mut self.input, rows, retained, end, pin, &mut left)
                .is_pending()
            {
                break;
            }
            if self.object.state.is_done() {
                return Ok(Poll::Ready((boundary, left)));
            }
            if boundary.is_continue() && self.cursor.absolute == self.input.len() {
                return Ok(Poll::Ready((boundary, left)));
            }
            if left == 0 {
                break;
            }
            Object::advance::<false>(
                &mut self.object.state,
                &mut self.object.selection,
                schema,
                &self.input,
                &mut self.cursor,
                &Cursor::new(),
                &mut left,
            )?;
        }
        Ok(Poll::Pending)
    }
}
