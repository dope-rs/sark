use crate::field::metadata::hpack::decode::{
    decoder::{Core, literal, lookup},
    limit, mode,
    phase::State,
    strings,
};
use crate::{
    field::metadata::{section::rules, strings::Encoding},
    payload::compress::dynamic::insert::stages,
};

pub(in crate::field::metadata::hpack::decode) fn start<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    budget: &mut limit::Budget,
    first: u8,
    mask: u8,
    target: limit::Integer,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    match target {
        limit::Integer::Indexed | limit::Integer::LiteralName(_) => core.field(budget)?,
        limit::Integer::DynamicSize => {}
    }
    let prefix = first & mask;
    if prefix < mask {
        apply::<M, A>(core, table, budget, u64::from(prefix), target, sink)
    } else {
        Ok(State::Integer(
            table,
            limit::Number::new(u64::from(mask)),
            target,
        ))
    }
}

pub(in crate::field::metadata::hpack::decode) fn apply<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    mut table: stages::Ready,
    budget: &mut limit::Budget,
    value: u64,
    target: limit::Integer,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    match target {
        limit::Integer::Indexed => {
            let field = lookup::get(&table, value as usize)?;
            M::field::<A>(sink, budget, field.name(), field.valued())?;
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

pub(in crate::field::metadata::hpack::decode) fn name_prefix<M: mode::Kind>(
    core: &mut Core,
    table: stages::Ready,
    context: limit::Literal<M>,
    first: u8,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let (value, encoding) = strings::prefix(first);
    if value < 0x7f {
        name_length(core, table, context, u64::from(value), encoding, sink)
    } else {
        Ok(State::ReadyNameLength(
            table,
            context,
            limit::LengthState::new(encoding),
        ))
    }
}

pub(in crate::field::metadata::hpack::decode) fn name_length<M: mode::Kind>(
    core: &mut Core,
    table: stages::Ready,
    context: limit::Literal<M>,
    value: u64,
    encoding: Encoding,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let len = strings::length(value)?;
    let retain = match (context.route(), encoding) {
        (mode::NameRoute::Retain, Encoding::Huffman) => strings::Retention::Retained,
        (mode::NameRoute::Retain, Encoding::Plain) => match context.limit().admit(len) {
            limit::Admission::Admitted => strings::Retention::Retained,
            limit::Admission::Exceeded => strings::Retention::Counted,
        },
        (mode::NameRoute::Count, _) => strings::Retention::Counted,
    };
    core.name_scratch.clear();
    let string = limit::StringState::new(len, encoding, retain);
    if len != 0 {
        return Ok(State::ReadyNameString(table, context, string));
    }
    let (decoder, context) = literal::name(core, table, context, 0, retain, sink)?;
    Ok(State::ReadyValuePrefix(decoder, context))
}

pub(in crate::field::metadata::hpack::decode) fn value_prefix<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    budget: &mut limit::Budget,
    context: limit::Named<M>,
    first: u8,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let (value, encoding) = strings::prefix(first);
    if value < 0x7f {
        value_length::<M, A>(
            core,
            table,
            budget,
            context,
            u64::from(value),
            encoding,
            sink,
        )
    } else {
        Ok(State::ReadyValueLength(
            table,
            context,
            limit::LengthState::new(encoding),
        ))
    }
}

pub(in crate::field::metadata::hpack::decode) fn value_length<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    budget: &mut limit::Budget,
    mut context: limit::Named<M>,
    value: u64,
    encoding: Encoding,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let len = match strings::length(value) {
        Ok(len) => len,
        Err(error) => return Err(M::failed(table, context.mode, sink, error.into())),
    };
    let limit = context.limit();
    let retain = match (context.route(), encoding) {
        (mode::Route::Retain, Encoding::Huffman) => strings::Retention::Retained,
        (mode::Route::Retain, Encoding::Plain) => match limit.admit(len) {
            limit::Admission::Admitted => strings::Retention::Retained,
            limit::Admission::Exceeded => strings::Retention::Counted,
        },
        (
            mode::Route::Count
            | mode::Route::Validate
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

pub(in crate::field::metadata::hpack::decode) fn staged_name_prefix<M: mode::Kind>(
    core: &mut Core,
    table: stages::Name,
    context: limit::Literal<M>,
    first: u8,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let (value, encoding) = strings::prefix(first);
    if value < 0x7f {
        staged_name_length(core, table, context, u64::from(value), encoding, sink)
    } else {
        Ok(State::StagedNameLength(
            table,
            context,
            limit::LengthState::new(encoding),
        ))
    }
}

pub(in crate::field::metadata::hpack::decode) fn staged_name_length<M: mode::Kind>(
    core: &mut Core,
    table: stages::Name,
    context: limit::Literal<M>,
    value: u64,
    encoding: Encoding,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let len = strings::length(value)?;
    core.name_scratch.clear();
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(State::StagedNameString(table, context, string));
    }
    let (decoder, context) = literal::staged_name(table, context, sink)?;
    Ok(State::StagedValuePrefix(decoder, context))
}

pub(in crate::field::metadata::hpack::decode) fn staged_value_prefix<
    M: mode::Kind,
    A: rules::Push,
>(
    core: &mut Core,
    table: stages::Value,
    budget: &mut limit::Budget,
    context: limit::Named<M>,
    first: u8,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let (value, encoding) = strings::prefix(first);
    if value < 0x7f {
        staged_value_length::<M, A>(
            core,
            table,
            budget,
            context,
            u64::from(value),
            encoding,
            sink,
        )
    } else {
        Ok(State::StagedValueLength(
            table,
            context,
            limit::LengthState::new(encoding),
        ))
    }
}

pub(in crate::field::metadata::hpack::decode) fn staged_value_length<
    M: mode::Kind,
    A: rules::Push,
>(
    core: &mut Core,
    table: stages::Value,
    budget: &mut limit::Budget,
    context: limit::Named<M>,
    value: u64,
    encoding: Encoding,
    sink: &mut M::Sink,
) -> Result<State<M>, M::Error> {
    let len = match strings::length(value) {
        Ok(len) => len,
        Err(error) => return Err(M::failed(table, context.mode, sink, error.into())),
    };
    core.value_scratch.clear();
    let string = limit::StringState::new(len, encoding, strings::Retention::Retained);
    if len != 0 {
        return Ok(State::StagedValueString(table, context, string));
    }
    let decoder = literal::staged_value::<M, A>(table, budget, context, sink)?;
    Ok(State::Representation(decoder))
}

const _: () = assert!(core::mem::size_of::<usize>() >= core::mem::size_of::<u64>());
