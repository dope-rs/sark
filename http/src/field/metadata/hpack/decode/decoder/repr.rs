use crate::field::metadata::hpack::decode::{
    decoder::{Core, literal},
    limit, mode,
    phase::Phase,
    strings,
};
use crate::{
    field::metadata::{block, section::rules, strings::Encoding},
    payload::compress::dynamic::insert::{self, stages},
};

pub(in crate::field::metadata::hpack::decode) fn apply<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    mut table: stages::Ready,
    budget: &mut limit::Budget,
    value: u64,
    target: limit::Integer,
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    match target {
        limit::Integer::Indexed => {
            M::field::<A>(sink, budget, &table, value as usize)?;
            Ok(Phase::Representation(table))
        }
        limit::Integer::LiteralName(index) => {
            literal::start::<M>(core, table, budget, value as usize, index, sink)
        }
        limit::Integer::DynamicSize => {
            core.resize(&mut table, budget, value as usize)?;
            Ok(Phase::Representation(table))
        }
    }
}

pub(in crate::field::metadata::hpack::decode) fn name_length<M: mode::Kind>(
    core: &mut Core,
    table: stages::Ready,
    context: literal::Literal,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    let retain = match encoding {
        Encoding::Huffman => M::RETENTION,
        Encoding::Plain => M::RETENTION.admit(context.limit, len),
    };
    core.name_scratch.clear();
    let string = limit::StringState::new(len, encoding, retain);
    if len != 0 {
        return Ok(Phase::ReadyNameString(table, context, string));
    }
    let context = context.saved(core, 0, retain, sink)?;
    Ok(Phase::ReadyValuePrefix(table, context))
}

pub(in crate::field::metadata::hpack::decode) fn value_length<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    budget: &mut limit::Budget,
    mut context: literal::Named<M::Active>,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    let limit = context.limit::<M>();
    let retain = match (context.route::<M>(), encoding) {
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
        return Ok(Phase::ReadyValueString(table, context, string));
    }
    let decoder = literal::value::<M, A>(core, table, budget, context, 0, retain, sink)?;
    Ok(Phase::Representation(decoder))
}

pub(in crate::field::metadata::hpack::decode) fn staged_name_length<M: mode::Kind>(
    table: insert::Draft<block::Scan>,
    context: literal::Literal,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(Phase::StagedNameString(table, context, string));
    }
    let (decoder, context) = literal::staged_name(table, context, sink)?;
    Ok(Phase::StagedValuePrefix(decoder, context))
}

pub(in crate::field::metadata::hpack::decode) fn staged_value_length<
    M: mode::Kind,
    A: rules::Push,
>(
    table: insert::Draft<block::Value>,
    budget: &mut limit::Budget,
    context: literal::Named<M::Active>,
    (len, encoding): (usize, Encoding),
    sink: &mut M,
) -> Result<Phase<M::Active>, M::Error> {
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(Phase::StagedValueString(table, context, string));
    }
    let decoder = literal::staged_value::<M, A>(table, budget, context, sink)?;
    Ok(Phase::Representation(decoder))
}

const _: () = assert!(core::mem::size_of::<usize>() >= core::mem::size_of::<u64>());
