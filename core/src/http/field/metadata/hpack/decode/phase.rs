use core::ops::ControlFlow;

use crate::http::{
    field::metadata::{block, integer::Continuation, section::rules, strings::Completion},
    payload::compress::dynamic::insert::{self, stages},
};

use crate::http::field::metadata::hpack::decode::decoder::literal::{Literal, Named};
use crate::http::field::metadata::hpack::decode::{
    self,
    decoder::{Core, complete, literal, payload, repr},
    limit::{self, Integer, LengthState, StringState},
    mode, strings,
};

pub(super) enum Phase<T> {
    Representation(stages::Ready),
    Integer(stages::Ready, Continuation, Integer),
    ReadyNamePrefix(stages::Ready, Literal),
    StagedNamePrefix(insert::Draft<block::Scan>, Literal),
    ReadyValuePrefix(stages::Ready, Named<T>),
    StagedValuePrefix(insert::Draft<block::Value>, Named<T>),
    ReadyNameLength(stages::Ready, Literal, LengthState),
    StagedNameLength(insert::Draft<block::Scan>, Literal, LengthState),
    ReadyValueLength(stages::Ready, Named<T>, LengthState),
    StagedValueLength(insert::Draft<block::Value>, Named<T>, LengthState),
    ReadyNameString(stages::Ready, Literal, StringState),
    StagedNameString(insert::Draft<block::Scan>, Literal, StringState),
    ReadyValueString(stages::Ready, Named<T>, StringState),
    StagedValueString(insert::Draft<block::Value>, Named<T>, StringState),
}

impl<T> Phase<T> {
    pub(super) fn feed_all<'a, A: rules::Push, M: mode::Kind<Active = T>>(
        mut self,
        core: &mut Core,
        budget: &mut limit::Budget,
        parts: impl IntoIterator<Item = &'a [u8]>,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        for input in parts {
            self = self.decode::<A, M>(core, budget, input, sink)?;
        }
        Ok(self)
    }

    pub(super) fn finish<M: mode::Kind<Active = T>>(
        self,
        core: &Core,
        sink: &mut M,
    ) -> Result<stages::Ready, decode::Error> {
        match self {
            Self::Representation(table) => {
                core.check_resize()?;
                Ok(table)
            }
            state => {
                state.recycle(sink);
                Err(decode::Error::NeedMore)
            }
        }
    }

    fn recycle<M: mode::Kind<Active = T>>(self, sink: &mut M) {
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

    fn decode<A: rules::Push, M: mode::Kind<Active = T>>(
        self,
        core: &mut Core,
        budget: &mut limit::Budget,
        mut input: &[u8],
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        let mut phase = self;
        while let Some((&first, rest)) = input.split_first() {
            phase = match phase {
                Phase::Representation(decoder) => {
                    match complete::run::<M, A>(core, decoder, input, budget, sink) {
                        complete::Outcome::Complete(decoder) => {
                            return Ok(Phase::Representation(decoder));
                        }
                        complete::Outcome::Failed(cause) => return Err(cause),
                        complete::Outcome::Integer(table, number, target) => {
                            if !matches!(target, Integer::DynamicSize) {
                                core.check_resize()?;
                            }
                            return Ok(Phase::Integer(table, number, target));
                        }
                        complete::Outcome::Literal(table, index, name, tail) => {
                            core.check_resize()?;
                            input = tail;
                            literal::start::<M>(core, table, budget, name, index, sink)?
                        }
                    }
                }
                Phase::Integer(decoder, mut number, target) => {
                    match number.try_feed(&mut input).map_err(decode::Error::from)? {
                        ControlFlow::Break(value) => {
                            repr::apply::<M, A>(core, decoder, budget, value, target, sink)?
                        }
                        ControlFlow::Continue(()) => Phase::Integer(decoder, number, target),
                    }
                }
                Phase::ReadyNamePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => {
                            repr::name_length(core, decoder, context, parsed, sink)?
                        }
                        ControlFlow::Continue(length) => {
                            Phase::ReadyNameLength(decoder, context, length)
                        }
                    }
                }
                Phase::ReadyNameLength(decoder, context, mut length) => {
                    let ControlFlow::Break(parsed) = length.feed(&mut input)? else {
                        return Ok(Phase::ReadyNameLength(decoder, context, length));
                    };
                    repr::name_length(core, decoder, context, parsed, sink)?
                }
                Phase::StagedNamePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => {
                            repr::staged_name_length(decoder, context, parsed, sink)?
                        }
                        ControlFlow::Continue(length) => {
                            Phase::StagedNameLength(decoder, context, length)
                        }
                    }
                }
                Phase::StagedNameLength(decoder, context, mut length) => {
                    let ControlFlow::Break(parsed) = length.feed(&mut input)? else {
                        return Ok(Phase::StagedNameLength(decoder, context, length));
                    };
                    repr::staged_name_length(decoder, context, parsed, sink)?
                }
                Phase::ReadyValuePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => repr::value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        ControlFlow::Continue(length) => {
                            Phase::ReadyValueLength(decoder, context, length)
                        }
                    }
                }
                Phase::ReadyValueLength(decoder, context, mut length) => {
                    match length.feed(&mut input) {
                        Ok(ControlFlow::Continue(())) => {
                            return Ok(Phase::ReadyValueLength(decoder, context, length));
                        }
                        Ok(ControlFlow::Break(parsed)) => repr::value_length::<M, A>(
                            core, decoder, budget, context, parsed, sink,
                        )?,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    }
                }
                Phase::StagedValuePrefix(decoder, context) => {
                    input = rest;
                    match LengthState::prefix(first) {
                        ControlFlow::Break(parsed) => repr::staged_value_length::<M, A>(
                            decoder, budget, context, parsed, sink,
                        )?,
                        ControlFlow::Continue(length) => {
                            Phase::StagedValueLength(decoder, context, length)
                        }
                    }
                }
                Phase::StagedValueLength(decoder, context, mut length) => {
                    match length.feed(&mut input) {
                        Ok(ControlFlow::Continue(())) => {
                            return Ok(Phase::StagedValueLength(decoder, context, length));
                        }
                        Ok(ControlFlow::Break(parsed)) => repr::staged_value_length::<M, A>(
                            decoder, budget, context, parsed, sink,
                        )?,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    }
                }
                Phase::ReadyNameString(decoder, context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    payload::name::<M>(&mut core.name_scratch, &mut string, &context, bytes)?;
                    Self::ready_name(core, decoder, context, string, sink)?
                }
                Phase::StagedNameString(mut decoder, context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    match payload::feed(decoder.writer(), &mut string, bytes)? {
                        payload::Outcome::Stored => {
                            Self::staged_name(decoder, context, string, sink)?
                        }
                        payload::Outcome::Overflow => {
                            let retain =
                                M::RETENTION.admit(context.limit, string.string.decoded_len());
                            if matches!(retain, strings::Retention::Retained) {
                                let prefix = decoder.prefix();
                                core.name_scratch
                                    .copy_prefix(prefix)
                                    .map_err(decode::Error::Allocation)?;
                            } else {
                                core.name_scratch.clear();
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
                Phase::ReadyValueString(decoder, mut context, mut string) => {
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
                    Self::ready_value::<A, M>(core, decoder, context, string, budget, sink)?
                }
                Phase::StagedValueString(mut decoder, mut context, mut string) => {
                    let amount = input.len().min(string.string.remaining());
                    let bytes = &input[..amount];
                    input = &input[amount..];
                    let outcome = match payload::feed(decoder.writer(), &mut string, bytes) {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            return Err(M::failed(decoder, context.mode, sink, error.into()));
                        }
                    };
                    match outcome {
                        payload::Outcome::Stored => {
                            Self::staged_value::<A, M>(decoder, context, string, budget, sink)?
                        }
                        payload::Outcome::Overflow => {
                            let retain = M::RETENTION
                                .admit(context.limit::<M>(), string.string.decoded_len());
                            if matches!(retain, strings::Retention::Retained) {
                                core.name_scratch
                                    .copy_from(decoder.named())
                                    .map_err(decode::Error::Allocation)?;
                                core.value_scratch
                                    .copy_prefix(decoder.value_prefix())
                                    .map_err(decode::Error::Allocation)?;
                            } else {
                                core.name_scratch.clear();
                                core.value_scratch.clear();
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
                            Self::ready_value::<A, M>(core, decoder, context, string, budget, sink)?
                        }
                    }
                }
            };
        }
        Ok(phase)
    }

    fn ready_name<M: mode::Kind<Active = T>>(
        core: &mut Core,
        decoder: stages::Ready,
        context: Literal,
        string: limit::StringState,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(Phase::ReadyNameString(decoder, context, string)),
            Completion::Complete => {}
        }
        let len = string.string.finish().map_err(decode::Error::from)?;
        let context = context.saved(core, len, string.retention, sink)?;
        Ok(Phase::ReadyValuePrefix(decoder, context))
    }

    fn ready_value<A: rules::Push, M: mode::Kind<Active = T>>(
        core: &mut Core,
        decoder: stages::Ready,
        mut context: Named<T>,
        string: limit::StringState,
        budget: &mut limit::Budget,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(Phase::ReadyValueString(decoder, context, string)),
            Completion::Complete => {}
        }
        let len = match string.string.finish().map_err(decode::Error::from) {
            Ok(len) => len,
            Err(error) => return Err(M::failed(decoder, context.mode, sink, error.into())),
        };
        if let mode::Route::Validate(check) = context.route::<M>() {
            M::validate(sink, check, string.validation.finish());
        }
        let decoder =
            literal::value::<M, A>(core, decoder, budget, context, len, string.retention, sink)?;
        Ok(Phase::Representation(decoder))
    }

    fn staged_name<M: mode::Kind<Active = T>>(
        decoder: insert::Draft<block::Scan>,
        context: Literal,
        string: limit::StringState,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(Phase::StagedNameString(decoder, context, string)),
            Completion::Complete => {}
        }
        string.string.finish().map_err(decode::Error::from)?;
        let (decoder, context) = literal::staged_name(decoder, context, sink)?;
        Ok(Phase::StagedValuePrefix(decoder, context))
    }

    fn staged_value<A: rules::Push, M: mode::Kind<Active = T>>(
        decoder: insert::Draft<block::Value>,
        context: Named<T>,
        string: limit::StringState,
        budget: &mut limit::Budget,
        sink: &mut M,
    ) -> Result<Self, M::Error> {
        match string.string.completion() {
            Completion::Pending => return Ok(Phase::StagedValueString(decoder, context, string)),
            Completion::Complete => {}
        }
        if let Err(error) = string.string.finish().map_err(decode::Error::from) {
            return Err(M::failed(decoder, context.mode, sink, error.into()));
        }
        let decoder = literal::staged_value::<M, A>(decoder, budget, context, sink)?;
        Ok(Phase::Representation(decoder))
    }
}
