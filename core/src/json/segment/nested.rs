use std::{
    convert::Infallible,
    mem,
    num::NonZero,
    ops::ControlFlow,
    task::{Poll, ready},
};

use o3::{
    alloc::{self, Global},
    buffer::storage,
};

use crate::json::{
    self, Error,
    input::Nesting,
    parsing,
    segment::{
        self, Admitted, Cursor, Decode, Layout, Sequence,
        input::{Input, Split},
        scanner::{Object, Released, Stream},
        sealed::{Phase, Selection, Table, transfer},
    },
};

type Worker<'d, S, F> = Box<Phase<'d, S, (), F>>;

/// Cooperative materialization of a JSON array whose elements are generated
/// JSON objects.
pub struct Nested<'d, T: Decode<C>, C: Copy = ()> {
    input: Input<'d>,
    cursor: Cursor,
    state: State<'d, T, C>,
    spare: Option<Worker<'d, T::State<'d>, T::Fields>>,
    context: C,
    values: Vec<T>,
    error: Option<Result<(), parsing::Error<'d>>>,
}

enum State<'d, T: Decode<C>, C: Copy> {
    Array(Sequence),
    Object {
        row: Row<'d>,
        table: Selection<T::Fields>,
    },
    Invalid(Nesting),
    Decoding(Worker<'d, T::State<'d>, T::Fields>),
}

enum Row<'d> {
    Scan(Cursor, segment::State<'d>),
    Transfer(Split<'d>),
}

impl<'d, T: Decode> Nested<'d, T> {
    pub(in crate::json) fn try_json(input: storage::Shared) -> json::Result<Self> {
        Ok(Self::with_input(Input::try_json(input)?, ()))
    }
}

impl<'d, T: Decode<C>, C: Copy> Nested<'d, T, C> {
    /// Retires completed nested values within the caller's work budget.
    pub fn retire(values: &mut Vec<T>, budget: &mut usize) -> Poll<()> {
        while let Some(value) = values.last_mut() {
            if *budget == 0 || <T as Decode<C>>::release(value, budget).is_pending() || *budget == 0
            {
                return Poll::Pending;
            }
            values.truncate(values.len() - 1);
            *budget -= 1;
        }
        Poll::Ready(())
    }

    pub fn admitted(input: Admitted<'d>, context: C) -> Self {
        Self::with_input(input.input, context)
    }

    fn with_input(input: Input<'d>, context: C) -> Self {
        Self {
            input,
            cursor: Cursor::new(),
            state: State::Array(Sequence::Leading),
            spare: None,
            values: Vec::new(),
            context,
            error: None,
        }
    }

    fn advance(
        &mut self,
        budget: NonZero<usize>,
    ) -> Result<ControlFlow<Vec<T>>, parsing::Error<'d>> {
        let mut left = budget.get();
        while let Some(work) = NonZero::new(left) {
            let input = &mut self.input;
            match &mut self.state {
                State::Array(seq) => {
                    let (byte, start) = match seq.next(&mut self.cursor, input, &mut left)? {
                        Poll::Pending => break,
                        Poll::Ready(None) => {
                            return Ok(ControlFlow::Break(mem::take(&mut self.values)));
                        }
                        Poll::Ready(Some(element)) => element,
                    };
                    self.state = match byte {
                        b'{' => State::Object {
                            row: Row::Scan(start, segment::State::NameOrEnd),
                            table: Selection::default(),
                        },
                        b'[' if !input.is_admitted() => State::Invalid(Nesting::start(byte)?),
                        _ => return Err(Error::Invalid.into()),
                    };
                }
                State::Invalid(nesting) => {
                    if self.cursor.compound(input, nesting, &mut left)? {
                        return Err(Error::Invalid.into());
                    }
                }
                State::Object { row, table } => {
                    if let Row::Scan(start, state) = row {
                        let last = loop {
                            if left == 0 {
                                return Ok(ControlFlow::Continue(()));
                            }
                            let last = self.cursor.segment;
                            Object::advance::<true>(
                                state,
                                table,
                                T::Fields::declaration(T::SCHEMA),
                                input,
                                &mut self.cursor,
                                start,
                                &mut left,
                            )?;
                            if matches!(state, segment::State::Trailing) {
                                break last;
                            }
                        };
                        if table.retained() != 0 {
                            *row = Row::Transfer(Split::between(
                                input,
                                start.absolute..self.cursor.absolute,
                                start.segment,
                                last,
                            )?);
                        }
                        Global
                            .try_reserve(&mut self.values, 1)
                            .map_err(Error::Allocation)?;
                    }
                    if let Row::Transfer(split) = row
                        && !transfer(split, input, &mut left)?
                    {
                        break;
                    }
                    let mut worker = match self.spare.take() {
                        Some(worker) => worker,
                        None => Global.try_box(Phase::Empty).map_err(Error::Exhausted)?,
                    };
                    let input = match row {
                        Row::Scan(..) => Input::empty(),
                        Row::Transfer(split) => mem::replace(&mut split.output, Input::empty()),
                    };
                    *worker = Phase::prepare(input, table, Stream::new(), ());
                    self.state = State::Decoding(worker);
                }
                State::Decoding(worker) => match worker.poll::<T, C, Infallible>(
                    work,
                    ControlFlow::Break(()),
                    self.context,
                    &mut Released::new(),
                ) {
                    Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
                    Poll::Pending => return Ok(ControlFlow::Continue(())),
                    Poll::Ready(Ok(ControlFlow::Break(((), value)))) => {
                        alloc::raw::Vacant::new(&mut self.values).insert(value);
                        let State::Decoding(worker) =
                            mem::replace(&mut self.state, State::Array(Sequence::Delimiter))
                        else {
                            unreachable!("worker")
                        };
                        self.spare = Some(worker);
                        return Ok(ControlFlow::Continue(()));
                    }
                    Poll::Ready(Err(error)) => return Err(error),
                },
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

impl<'d, T: Decode<C>, C: Copy> segment::Materialize<'d, Vec<T>> for Nested<'d, T, C> {
    fn release(&mut self, budget: &mut usize) -> Poll<()> {
        self.error.get_or_insert(Ok(()));
        let state = match &mut self.state {
            State::Object { row, table } => {
                if let Row::Transfer(split) = row
                    && split.release(budget).is_pending()
                {
                    return Poll::Pending;
                }
                T::Fields::cancel(&mut table.values, budget)
            }
            State::Decoding(worker) => worker.release::<T>(budget),
            State::Array(_) | State::Invalid(_) => Poll::Ready(()),
        };
        if state.is_pending() {
            return Poll::Pending;
        }
        if Self::retire(&mut self.values, budget).is_pending() {
            return Poll::Pending;
        }
        self.input.release(budget)
    }

    fn step(&mut self, budget: NonZero<usize>) -> Poll<Result<Vec<T>, parsing::Error<'d>>> {
        if self.error.is_some() {
            ready!(self.release(&mut budget.get()));
            if let Some(Err(error)) = self.error.replace(Ok(())) {
                return Poll::Ready(Err(error));
            }
            return Poll::Pending;
        }
        match self.advance(budget) {
            Ok(ControlFlow::Continue(())) => Poll::Pending,
            Ok(ControlFlow::Break(values)) => Poll::Ready(Ok(values)),
            Err(error) => {
                self.error = Some(Err(error));
                Poll::Pending
            }
        }
    }
}
