use crate::field::metadata::hpack::decode::{
    decoder::{Core, literal},
    limit, mode,
    phase::State,
    strings,
};
use crate::{
    field::metadata::{section::rules, strings::Encoding},
    payload::compress::dynamic::insert::{self, stages},
};

pub(in crate::field::metadata::hpack::decode) fn apply<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    mut table: stages::Ready,
    budget: &mut limit::Budget,
    value: u64,
    target: limit::Integer,
    sink: &mut M,
) -> Result<State<M>, M::Error> {
    match target {
        limit::Integer::Indexed => {
            M::field::<A>(sink, budget, &table, value as usize)?;
            Ok(State::Representation(table))
        }
        limit::Integer::LiteralName(index) => {
            literal::start::<M>(core, table, budget, value as usize, index, sink)
        }
        limit::Integer::DynamicSize => {
            core.resize(&mut table, budget, value as usize)?;
            Ok(State::Representation(table))
        }
    }
}

pub(in crate::field::metadata::hpack::decode) fn name_length<M: mode::Kind>(
    core: &mut Core,
    table: stages::Ready,
    context: literal::Literal,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<State<M>, M::Error> {
    let retain = match encoding {
        Encoding::Huffman => M::RETENTION,
        Encoding::Plain => M::RETENTION.admit(context.limit, len),
    };
    core.name_scratch.clear();
    let string = limit::StringState::new(len, encoding, retain);
    if len != 0 {
        return Ok(State::ReadyNameString(table, context, string));
    }
    let context = context.saved(core, 0, retain, sink)?;
    Ok(State::ReadyValuePrefix(table, context))
}

pub(in crate::field::metadata::hpack::decode) fn value_length<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    budget: &mut limit::Budget,
    mut context: literal::Named<M>,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<State<M>, M::Error> {
    let limit = context.limit();
    let retain = match (context.route(), encoding) {
        (mode::Route::Retain, Encoding::Huffman) => strings::Retention::Retained,
        (mode::Route::Retain, Encoding::Plain) => strings::Retention::Retained.admit(limit, len),
        (
            mode::Route::Count
            | mode::Route::Validate(_)
            | mode::Route::Direct(_)
            | mode::Route::Scratch(_),
            _,
        ) => strings::Retention::Counted,
    };
    core.value_scratch.clear();
    let string = limit::StringState::new(len, encoding, retain);
    if len != 0 {
        return Ok(State::ReadyValueString(table, context, string));
    }
    let decoder = literal::value::<M, A>(core, table, budget, context, 0, retain, sink)?;
    Ok(State::Representation(decoder))
}

pub(in crate::field::metadata::hpack::decode) fn staged_name_length<M: mode::Kind>(
    table: insert::Name,
    context: literal::Literal,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<State<M>, M::Error> {
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(State::StagedNameString(table, context, string));
    }
    let (decoder, context) = literal::staged_name(table, context, sink)?;
    Ok(State::StagedValuePrefix(decoder, context))
}

pub(in crate::field::metadata::hpack::decode) fn staged_value_length<
    M: mode::Kind,
    A: rules::Push,
>(
    table: insert::Value,
    budget: &mut limit::Budget,
    context: literal::Named<M>,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<State<M>, M::Error> {
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(State::StagedValueString(table, context, string));
    }
    let decoder = literal::staged_value::<M, A>(table, budget, context, sink)?;
    Ok(State::Representation(decoder))
}

const _: () = assert!(core::mem::size_of::<usize>() >= core::mem::size_of::<u64>());
