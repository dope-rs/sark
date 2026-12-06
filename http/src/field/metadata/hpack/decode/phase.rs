use core::ops::ControlFlow;

use crate::{
    field::metadata::{section::rules, strings::Completion},
    payload::compress::dynamic::insert::stages,
};

use crate::field::metadata::hpack::decode::decoder::literal::{Literal, Named};
use crate::field::metadata::hpack::decode::{
    self, Admission,
    decoder::{Core, complete, literal, payload, repr},
    limit::{self, Integer, LengthState, Number, StringState},
    mode, strings,
};

pub(super) struct Phase<M: mode::Kind> {
    state: State<M>,
    core: Core,
}

impl<M: mode::Kind> Phase<M> {
    pub(super) fn new(decoder: decode::Decoder) -> Self {
        let decode::Decoder {
            dyn_table: table,
            core,
        } = decoder;
        Self {
            state: State::Representation(table),
            core,
        }
    }

    pub(super) fn feed_all<'a, A: rules::Push>(
        mut self,
        budget: &mut limit::Budget,
        parts: impl IntoIterator<Item = &'a [u8]>,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        for input in parts {
            self.state = self
                .state
                .decode::<A>(&mut self.core, budget, input, sink)?;
        }
        Ok(self)
    }

    pub(super) fn finish(self, sink: &mut M) -> Result<decode::Decoder, decode::Error> {
        match self.state {
            State::Representation(table) => decode::Decoder {
                dyn_table: table,
                core: self.core,
            }
            .finish(),
            state => {
                state.recycle(sink);
                Err(decode::Error::NeedMore)
            }
        }
    }
}

pub(super) enum State<M: mode::Kind> {
    Representation(stages::Ready),
    Integer(stages::Ready, Number, Integer),
    ReadyNamePrefix(stages::Ready, Literal),
    StagedNamePrefix(stages::Name, Literal),
    ReadyValuePrefix(stages::Ready, Named<M>),
    StagedValuePrefix(stages::Value, Named<M>),
    ReadyNameLength(stages::Ready, Literal, LengthState),
    StagedNameLength(stages::Name, Literal, LengthState),
    ReadyValueLength(stages::Ready, Named<M>, LengthState),
    StagedValueLength(stages::Value, Named<M>, LengthState),
    ReadyNameString(stages::Ready, Literal, StringState),
    StagedNameString(stages::Name, Literal, StringState),
    ReadyValueString(stages::Ready, Named<M>, StringState),
    StagedValueString(stages::Value, Named<M>, StringState),
}

impl<M: mode::Kind> State<M> {
    fn recycle(self, sink: &mut M) {
        match self {
            Self::ReadyValuePrefix(table, context)
            | Self::ReadyValueLength(table, context, _)
            | Self::ReadyValueString(table, context, _) => {
                M::discard(table, context.mode, sink);
            }
            Self::StagedValuePrefix(table, context)
            | Self::StagedValueLength(table, context, _)
            | Self::StagedValueString(table, context, _) => {
                M::discard(table, context.mode, sink);
            }
            Self::Representation(_)
            | Self::Integer(..)
            | Self::ReadyNamePrefix(..)
            | Self::StagedNamePrefix(..)
            | Self::ReadyNameLength(..)
            | Self::StagedNameLength(..)
            | Self::ReadyNameString(..)
            | Self::StagedNameString(..) => {}
        }
    }

    fn decode<A: rules::Push>(
        self,
        core: &mut Core,
        budget: &mut limit::Budget,
        mut input: &[u8],
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        let mut phase = self;
        while let Some((&first, rest)) = input.split_first() {
            phase = match phase {
                State::Representation(decoder) => {
                    match complete::run::<M, A>(core, decoder, &mut input, budget, sink) {
                        complete::Outcome::Complete(decoder) => State::Representation(decoder),
                        complete::Outcome::Failed(cause) => return Err(cause),
                        complete::Outcome::Integer(table, number, target) => {
                            if !matches!(target, Integer::DynamicSize) {
                                core.field(budget)?;
                            }
                            State::Integer(table, number, target)
                        }
                        complete::Outcome::Literal(table, index, name) => {
                            core.field(budget)?;
                            literal::start::<M>(core, table, budget, name, index, sink)?
                        }
                    }
                }
                State::Integer(decoder, mut number, target) => match number.feed(&mut input)? {
                    limit::Progress::Complete => {
                        repr::apply::<M, A>(core, decoder, budget, number.value(), target, sink)?
                    }
                    limit::Progress::Pending => State::Integer(decoder, number, target),
                },
                State::ReadyNamePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => {
                            repr::name_length(core, decoder, context, parsed, sink)?
                        }
                        ControlFlow::Continue(length) => {
                            State::ReadyNameLength(decoder, context, length)
                        }
                    }
                }
                State::ReadyNameLength(decoder, context, mut length) => {
                    if matches!(length.number.feed(&mut input)?, limit::Progress::Pending) {
                        return Ok(State::ReadyNameLength(decoder, context, length));
                    }
                    repr::name_length(core, decoder, context, length.finish()?, sink)?
                }
                State::StagedNamePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => {
                            repr::staged_name_length(core, decoder, context, parsed, sink)?
                        }
                        ControlFlow::Continue(length) => {
                            State::StagedNameLength(decoder, context, length)
                        }
                    }
                }
                State::StagedNameLength(decoder, context, mut length) => {
                    if matches!(length.number.feed(&mut input)?, limit::Progress::Pending) {
                        return Ok(State::StagedNameLength(decoder, context, length));
                    }
                    repr::staged_name_length(core, decoder, context, length.finish()?, sink)?
                }
                State::ReadyValuePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => repr::value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        ControlFlow::Continue(length) => {
                            State::ReadyValueLength(decoder, context, length)
                        }
                    }
                }
                State::ReadyValueLength(decoder, context, mut length) => {
                    let parsed = match length.number.feed(&mut input) {
                        Ok(limit::Progress::Pending) => {
                            return Ok(State::ReadyValueLength(decoder, context, length));
                        }
                        Ok(limit::Progress::Complete) => length.finish(),
                        Err(error) => Err(error),
                    };
                    match parsed {
                        Ok(parsed) => repr::value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    }
                }
                State::StagedValuePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => repr::staged_value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        ControlFlow::Continue(length) => {
                            State::StagedValueLength(decoder, context, length)
                        }
                    }
                }
                State::StagedValueLength(decoder, context, mut length) => {
                    let parsed = match length.number.feed(&mut input) {
                        Ok(limit::Progress::Pending) => {
                            return Ok(State::StagedValueLength(decoder, context, length));
                        }
                        Ok(limit::Progress::Complete) => length.finish(),
                        Err(error) => Err(error),
                    };
                    match parsed {
                        Ok(parsed) => repr::staged_value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    }
                }
                State::ReadyNameString(decoder, context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    payload::name::<M>(&mut core.name_scratch, &mut string, &context, bytes)?;
                    Self::ready_name(core, decoder, context, string, sink)?
                }
                State::StagedNameString(mut decoder, context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    match payload::feed(&mut decoder, &mut string, bytes)? {
                        payload::Outcome::Stored => {
                            Self::staged_name(decoder, context, string, sink)?
                        }
                        payload::Outcome::Overflow => {
                            let retain = match M::NAMES {
                                strings::Retention::Retained => {
                                    match context.limit.admit(string.string.decoded_len()) {
                                        Admission::Admitted => strings::Retention::Retained,
                                        Admission::Exceeded => strings::Retention::Counted,
                                    }
                                }
                                strings::Retention::Counted => strings::Retention::Counted,
                            };
                            core.name_scratch.clear();
                            if matches!(retain, strings::Retention::Retained) {
                                let prefix = decoder.prefix().map_err(decode::Error::from)?;
                                core.name_scratch
                                    .copy_prefix(prefix)
                                    .map_err(decode::Error::Allocation)?;
                            }
                            let decoder = decoder.discard();
                            string.retention = retain;
                            payload::name::<M>(
                                &mut core.name_scratch,
                                &mut string,
                                &context,
                                bytes,
                            )?;
                            Self::ready_name(core, decoder, context, string, sink)?
                        }
                    }
                }
                State::ReadyValueString(decoder, mut context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    if let Err(error) = payload::value::<M>(
                        &mut core.value_scratch,
                        &mut string,
                        &mut context,
                        bytes,
                        sink,
                    ) {
                        return Err(M::failed(decoder, context.mode, sink, error));
                    }
                    Self::ready_value::<A>(core, decoder, context, string, budget, sink)?
                }
                State::StagedValueString(mut decoder, mut context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    let outcome = match payload::feed(&mut decoder, &mut string, bytes) {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    };
                    match outcome {
                        payload::Outcome::Stored => {
                            Self::staged_value::<A>(decoder, context, string, budget, sink)?
                        }
                        payload::Outcome::Overflow => {
                            let limit = context.limit();
                            let retain = match context.route() {
                                mode::Route::Retain => {
                                    match limit.admit(string.string.decoded_len()) {
                                        Admission::Admitted => strings::Retention::Retained,
                                        Admission::Exceeded => strings::Retention::Counted,
                                    }
                                }
                                mode::Route::Count
                                | mode::Route::Validate(_)
                                | mode::Route::Direct(_)
                                | mode::Route::Scratch(_) => strings::Retention::Counted,
                            };
                            core.name_scratch.clear();
                            core.value_scratch.clear();
                            if matches!(retain, strings::Retention::Retained) {
                                core.name_scratch
                                    .copy_from(decoder.named().map_err(decode::Error::from)?)
                                    .map_err(decode::Error::Allocation)?;
                                core.value_scratch
                                    .copy_prefix(
                                        decoder.value_prefix().map_err(decode::Error::from)?,
                                    )
                                    .map_err(decode::Error::Allocation)?;
                            }
                            let decoder = decoder.discard();
                            string.retention = retain;
                            if let Err(error) = payload::value::<M>(
                                &mut core.value_scratch,
                                &mut string,
                                &mut context,
                                bytes,
                                sink,
                            ) {
                                return Err(M::failed(decoder, context.mode, sink, error));
                            }
                            Self::ready_value::<A>(core, decoder, context, string, budget, sink)?
                        }
                    }
                }
            };
        }
        Ok(phase)
    }

    fn ready_name(
        core: &mut Core,
        decoder: stages::Ready,
        context: Literal,
        string: limit::StringState,
        sink: &mut M,
    ) -> Result<State<M>, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(State::ReadyNameString(decoder, context, string)),
            Completion::Complete => {}
        }
        let len = string.string.finish().map_err(decode::Error::from)?;
        let context = context.saved(core, len, string.retention, sink)?;
        Ok(State::ReadyValuePrefix(decoder, context))
    }

    fn ready_value<A: rules::Push>(
        core: &mut Core,
        decoder: stages::Ready,
        mut context: Named<M>,
        string: limit::StringState,
        budget: &mut limit::Budget,
        sink: &mut M,
    ) -> Result<State<M>, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(State::ReadyValueString(decoder, context, string)),
            Completion::Complete => {}
        }
        let len = match string.string.finish().map_err(decode::Error::from) {
            Ok(len) => len,
            Err(error) => return Err(M::failed(decoder, context.mode, sink, error.into())),
        };
        if let mode::Route::Validate(check) = context.route() {
            M::validate(sink, check, string.validation.finish());
        }
        let decoder =
            literal::value::<M, A>(core, decoder, budget, context, len, string.retention, sink)?;
        Ok(State::Representation(decoder))
    }

    fn staged_name(
        decoder: stages::Name,
        context: Literal,
        string: limit::StringState,
        sink: &mut M,
    ) -> Result<State<M>, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(State::StagedNameString(decoder, context, string)),
            Completion::Complete => {}
        }
        string.string.finish().map_err(decode::Error::from)?;
        let (decoder, context) = literal::staged_name(decoder, context, sink)?;
        Ok(State::StagedValuePrefix(decoder, context))
    }

    fn staged_value<A: rules::Push>(
        decoder: stages::Value,
        context: Named<M>,
        string: limit::StringState,
        budget: &mut limit::Budget,
        sink: &mut M,
    ) -> Result<State<M>, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(State::StagedValueString(decoder, context, string)),
            Completion::Complete => {}
        }
        if let Err(error) = string.string.finish().map_err(decode::Error::from) {
            return Err(M::failed(decoder, context.mode, sink, error.into()));
        }
        let decoder = literal::staged_value::<M, A>(decoder, budget, context, sink)?;
        Ok(State::Representation(decoder))
    }
}
