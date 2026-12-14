use core::num::NonZero;
use std::ops::ControlFlow;

use sark_core::http::{
    field::metadata::{block, hpack::huffman::decoder, integer, strings},
    payload::compress::dynamic::insert::{self, stages, write},
};

use crate::qpack::{self, decoder::state, dynamics, statics, stream};

mod action;
pub mod error;

use action::{Action, Location, Op, Ready, Value};
use error::{Error, Overflow};
use stages::{Borrowed, View};

type Literal = strings::Cursor<()>;
type Phase = stages::Owner<Ready, Literal, Value>;
type Idle<'a> = stages::Idle<'a, Ready, Literal, Value>;
type Loan<'a, S> = stages::Loan<'a, S, Ready, Literal, Value>;

const _: [(); 5 * size_of::<usize>()] = [(); size_of::<Phase>()];

pub(crate) struct State {
    core: dynamics::Core,
    phase: Phase,
    /// Bytes this ingest has committed into its caller's feedback wire.
    growth: qpack::Growth,
}

enum Commit<'a> {
    Duplicate(Idle<'a>, u64),
    Insert(Loan<'a, block::Value>),
}

impl State {
    pub(super) fn new(table: dynamics::Table) -> Self {
        let (table, core) = table.into_parts();
        Self {
            core,
            phase: Phase::new(table, Ready::Instruction),
            growth: qpack::Growth::new(0),
        }
    }

    pub(super) fn table(&self) -> dynamics::View<'_> {
        self.core.view(self.phase.table())
    }

    /// Consumes each transport fragment once while its phase retains the table owner.
    pub(super) fn ingest(
        &mut self,
        feedback: &mut state::State,
        limit: usize,
        input: &[u8],
    ) -> (Result<qpack::Progress, Error>, qpack::Growth) {
        self.growth = qpack::Growth::new(0);
        match self.ingest_inner(feedback, limit, input) {
            Ok(progress) => (Ok(progress), self.growth),
            Err(error) => {
                self.phase.reset(Ready::Instruction);
                (Err(error), self.growth)
            }
        }
    }

    fn partial(&mut self, input: &mut &[u8]) -> Option<Result<(), Error>> {
        match self.phase.writing() {
            View::Name((string, window)) if string.remaining() > input.len() => Some(Self::feed(
                string,
                input,
                window.writer(),
                Error::NameEncoding,
            )),
            View::Value((Value::Literal(string), window)) if string.remaining() > input.len() => {
                Some(Self::feed(
                    string,
                    input,
                    window.writer(),
                    Error::ValueEncoding,
                ))
            }
            _ => None,
        }
    }

    fn feed(
        string: &mut Literal,
        input: &mut &[u8],
        writer: insert::Writer<'_, impl write::Phase>,
        error: Error,
    ) -> Result<(), Error> {
        string.insert(input, writer).map_err(|cause| match cause {
            decoder::DecodeError::InvalidEncoding(decoder::Error) => error,
            decoder::DecodeError::Sink(error) => Error::LiteralWrite(error),
        })
    }

    fn finish_name(table: Loan<'_, block::Scan>, string: Literal) -> Result<(), Error> {
        string
            .validate()
            .map_err(|decoder::Error| Error::NameEncoding)?;
        table.finish(Value::Header).map_err(Error::TableInsert)
    }

    fn finish_value(table: Loan<'_, block::Value>, string: Literal) -> Result<(), Error> {
        string
            .validate()
            .map_err(|decoder::Error| Error::ValueEncoding)?;
        table.pending(Value::Commit);
        Ok(())
    }

    fn ingest_inner(
        &mut self,
        feedback: &mut state::State,
        limit: usize,
        input: &[u8],
    ) -> Result<qpack::Progress, Error> {
        let mut rest = input;
        let mut insert = qpack::Insertion::None;
        let status = 'input: loop {
            if !rest.is_empty()
                && let Some(progress) = self.partial(&mut rest)
            {
                progress?;
                break state::Status::Clear;
            }
            let core = &mut self.core;
            let commit = 'commit: {
                let (action, start) = match self.phase.view() {
                    Borrowed::Ready(Ready::Commit(relative), table) => {
                        break 'commit Commit::Duplicate(table, relative);
                    }
                    Borrowed::Value(Value::Commit, table) => break 'commit Commit::Insert(table),
                    Borrowed::Ready(Ready::Instruction, table) => {
                        let Some((&first, tail)) = rest.split_first() else {
                            break 'input state::Status::Clear;
                        };
                        rest = tail;
                        let (op, mask) = Op::decode(first);
                        (Action::Instruction(table, op), Self::prefix(first, mask))
                    }
                    Borrowed::Value(Value::Header, table) => {
                        let Some((&first, tail)) = rest.split_first() else {
                            break 'input state::Status::Clear;
                        };
                        rest = tail;
                        let encoding = if first & 0x80 == 0 {
                            strings::Encoding::Plain
                        } else {
                            strings::Encoding::Huffman
                        };
                        (Action::Value(table, encoding), Self::prefix(first, 0x7f))
                    }
                    _ if rest.is_empty() => break 'input state::Status::Clear,
                    Borrowed::Ready(Ready::Number(op, number), table) => (
                        Action::Instruction(table, op),
                        ControlFlow::Continue(number),
                    ),
                    Borrowed::Value(Value::Length(encoding, number), table) => (
                        Action::Value(table, encoding),
                        ControlFlow::Continue(number),
                    ),
                    Borrowed::Name(mut string, mut table) => {
                        Self::feed(&mut string, &mut rest, table.writer(), Error::NameEncoding)?;
                        Self::finish_name(table, string)?;
                        continue 'input;
                    }
                    Borrowed::Value(Value::Literal(mut string), mut table) => {
                        Self::feed(&mut string, &mut rest, table.writer(), Error::ValueEncoding)?;
                        Self::finish_value(table, string)?;
                        continue 'input;
                    }
                };
                let value = match start {
                    ControlFlow::Break(value) => value,
                    ControlFlow::Continue(mut number) => {
                        let ControlFlow::Break(value) =
                            number.try_feed(&mut rest).map_err(|cause| {
                                Error::Integer(Overflow {
                                    position: input.len() - rest.len() - 1,
                                    value: cause.value,
                                    shift: cause.shift,
                                    byte: cause.byte,
                                })
                            })?
                        else {
                            match action {
                                Action::Instruction(table, op) => {
                                    table.pending(Ready::Number(op, number))
                                }
                                Action::Value(table, encoding) => {
                                    table.pending(Value::Length(encoding, number))
                                }
                            }
                            break 'input state::Status::Clear;
                        };
                        value
                    }
                };
                Self::apply(core, action, value)?;
                continue 'input;
            };
            let update = match feedback.try_prepare(
                stream::Instruction::InsertCountIncrement {
                    increment: NonZero::<u64>::MIN,
                },
                limit,
            ) {
                Ok(update) => update,
                Err(state::Error::Capacity(capacity)) => break state::Status::Blocked(capacity),
                Err(state::Error::Increment {
                    pending,
                    additional: added,
                }) => {
                    return Err(Error::FeedbackIncrement {
                        pending,
                        additional: added,
                    });
                }
            };
            match commit {
                Commit::Duplicate(mut table, relative) => {
                    core.duplicate(table.edit(), relative)
                        .map_err(Error::from)?;
                    table.pending(Ready::Instruction);
                }
                Commit::Insert(table) => {
                    let next = core.next().map_err(Error::from)?;
                    table.commit(Ready::Instruction);
                    core.commit(next);
                }
            }
            self.growth = self.growth.add(update.commit());
            insert = qpack::Insertion::Committed;
        };
        Ok(qpack::Progress {
            consumed: input.len() - rest.len(),
            insertion: insert,
            feedback: status,
        })
    }

    fn prefix(first: u8, mask: u8) -> ControlFlow<u64, integer::Continuation> {
        let prefix = first & mask;
        if prefix < mask {
            ControlFlow::Break(u64::from(prefix))
        } else {
            ControlFlow::Continue(integer::Continuation::new(u64::from(mask)))
        }
    }

    fn apply(core: &dynamics::Core, action: Action<'_>, value: u64) -> Result<(), Error> {
        match action {
            Action::Instruction(mut table, Op::Capacity) => {
                if value > usize::MAX as u64 {
                    return Err(Error::CapacityRange { value });
                }
                let capacity = value as usize;
                core.check_limit(capacity, table.table().capacity())
                    .map_err(Error::from)?;
                table.edit().set_limit(capacity);
                table.pending(Ready::Instruction);
                Ok(())
            }
            Action::Instruction(table, Op::Duplicate) => {
                table.pending(Ready::Commit(value));
                Ok(())
            }
            Action::Instruction(table, Op::Reference(location)) => {
                let name = table.begin().map_err(Error::TableCapacity)?;
                match location {
                    Location::Dynamic => {
                        if value > usize::MAX as u64 {
                            return Err(Error::DynamicReference {
                                relative: value,
                                resident: name.table().entry_count(),
                            });
                        }
                        name.copy(value as usize, Value::Header)
                            .map_err(|error| match error {
                                insert::Error::Index { len, .. } => Error::DynamicReference {
                                    relative: value,
                                    resident: len,
                                },
                                error => Error::TableInsert(error),
                            })
                    }
                    Location::Static => {
                        let entry = statics::TABLE.resolve(value).map_err(Error::from)?;
                        name.set_name(entry, Value::Header)
                            .map_err(Error::TableInsert)
                    }
                }
            }
            Action::Instruction(table, Op::Literal(encoding)) => {
                if value > usize::MAX as u64 {
                    return Err(Error::NameRange { value });
                }
                let name = table.begin().map_err(Error::TableCapacity)?;
                let string = Literal::staged(value as usize, encoding);
                if value == 0 {
                    Self::finish_name(name, string)
                } else {
                    name.pending(string);
                    Ok(())
                }
            }
            Action::Value(table, encoding) => {
                if value > usize::MAX as u64 {
                    return Err(Error::ValueRange { value });
                }
                let string = Literal::staged(value as usize, encoding);
                if value == 0 {
                    Self::finish_value(table, string)
                } else {
                    table.pending(Value::Literal(string));
                    Ok(())
                }
            }
        }
    }
}

const _: () = assert!(core::mem::size_of::<qpack::Progress>() <= 2 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Error>() <= 4 * core::mem::size_of::<usize>());

const _: [(); size_of::<[usize; 8]>()] = [(); size_of::<State>()];
