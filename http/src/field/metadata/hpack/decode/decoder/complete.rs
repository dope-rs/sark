use core::{num::NonZero, ops::ControlFlow};

use crate::{
    field::metadata::{block, integer::Continuation, section::rules},
    payload::compress::dynamic::insert::stages,
};

use crate::field::metadata::hpack::decode::{
    self, Admission,
    decoder::{
        Core,
        literal::{self, Literal, Path},
        lookup, payload,
    },
    limit, mode, strings,
};

pub(in crate::field::metadata::hpack::decode) enum Outcome<'a, E> {
    Complete(stages::Ready),
    Integer(stages::Ready, Continuation, limit::Integer),
    Literal(stages::Ready, mode::Index, usize, &'a [u8]),
    Failed(E),
}

enum Name<'a> {
    Literal(strings::Encoded<'a>),
    Indexed(NonZero<usize>),
}

fn literal_parts<'a>(
    number: usize,
    input: &mut &'a [u8],
) -> Result<(Name<'a>, strings::Encoded<'a>), decode::Error> {
    let name = match NonZero::new(number) {
        Some(index) => Name::Indexed(index),
        None => Name::Literal(strings::Encoded::take(input)?),
    };
    Ok((name, strings::Encoded::take(input)?))
}

pub(in crate::field::metadata::hpack::decode) fn run<'a, M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    mut table: stages::Ready,
    mut input: &'a [u8],
    budget: &mut limit::Budget,
    sink: &mut M,
) -> Outcome<'a, M::Error> {
    while let Some((&first, mut tail)) = input.split_first() {
        let (mask, target) = match first {
            0x80.. => (0x7f, limit::Integer::Indexed),
            0x40..=0x7f => (0x3f, limit::Integer::LiteralName(mode::Index::Indexed)),
            0x20..=0x3f => (0x1f, limit::Integer::DynamicSize),
            0x10..=0x1f => (0x0f, limit::Integer::LiteralName(mode::Index::Never)),
            _ => (0x0f, limit::Integer::LiteralName(mode::Index::Plain)),
        };
        let prefix = first & mask;
        let value = if prefix < mask {
            usize::from(prefix)
        } else {
            let mut number = Continuation::new(u64::from(mask));
            match number.try_feed(&mut tail) {
                Ok(ControlFlow::Break(value)) => value as usize,
                Ok(ControlFlow::Continue(())) => {
                    return Outcome::Integer(table, number, target);
                }
                Err(cause) => return Outcome::Failed(decode::Error::from(cause).into()),
            }
        };
        let result = match target {
            limit::Integer::Indexed => match core.check_resize() {
                Ok(()) => M::field::<A>(sink, budget, &table, value),
                Err(cause) => Err(cause.into()),
            },
            limit::Integer::LiteralName(index) => {
                let mut bytes = tail;
                let (name, encoded) = match literal_parts(value, &mut bytes) {
                    Ok(field) => field,
                    Err(decode::Error::NeedMore) => {
                        return Outcome::Literal(table, index, value, tail);
                    }
                    Err(cause) => return Outcome::Failed(cause.into()),
                };
                tail = bytes;
                match read_literal::<M, A>(core, table, index, name, encoded, budget, sink) {
                    Ok(decoder) => {
                        table = decoder;
                        Ok(())
                    }
                    Err(cause) => return Outcome::Failed(cause),
                }
            }
            limit::Integer::DynamicSize => core
                .resize(&mut table, budget, value)
                .map_err(M::Error::from),
        };
        if let Err(cause) = result {
            return Outcome::Failed(cause);
        }
        input = tail;
    }
    Outcome::Complete(table)
}

fn read_literal<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    index: mode::Index,
    name: Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M,
) -> Result<stages::Ready, M::Error> {
    core.check_resize()?;
    match index {
        mode::Index::Plain | mode::Index::Never => {
            read_plain::<M, A>(core, table, index, name, value, budget, sink)
        }
        mode::Index::Indexed => read_indexed::<M, A>(core, table, name, value, budget, sink),
    }
}

fn read_plain<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    index: mode::Index,
    name: Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M,
) -> Result<stages::Ready, M::Error> {
    let context = Literal::new(&table, budget, index);
    let (len, name) = match name {
        Name::Literal(encoded) => {
            encoded.try_retain(&mut core.name_scratch, context.retention::<M>())?
        }
        Name::Indexed(index) => {
            let (name, _) = lookup::get(&table, index.get())?;
            let len = name.span().len();
            let retained = match context.retention::<M>().admit(len) {
                Admission::Admitted => Some(name),
                Admission::Exceeded => None,
            };
            (len, retained)
        }
    };
    let mut context = context.begin(sink, name, len)?;
    let limit = context.limit::<M>();
    let result = match context.route::<M>() {
        mode::Route::Retain => value
            .try_retain(&mut core.value_scratch, limit)
            .map_err(M::Error::from),
        mode::Route::Count => value
            .decoded_len()
            .map(|decoded| (decoded.len, None))
            .map_err(M::Error::from),
        mode::Route::Validate(check) => match value.validate() {
            Ok((decoded, valid)) => {
                M::validate(sink, check, valid);
                Ok((decoded.len, None))
            }
            Err(cause) => Err(cause.into()),
        },
        mode::Route::Direct(field) => value.emit(sink, field).map(|value| (value.len, None)),
        mode::Route::Scratch(field) => value.emit(sink, field).map(|value| (value.len, None)),
    };
    let value = match result {
        Ok(value) => value,
        Err(error) => return Err(M::failed(table, context.mode, sink, error)),
    };
    M::finish::<A>(context.mode, sink, budget, record(name, value))?;
    Ok(table)
}

fn record<'a>(
    name: Option<block::Named<'a>>,
    (len, value): (usize, Option<block::Valued<'a>>),
) -> mode::Record<'a> {
    match (name, value) {
        (Some(name), Some(value)) => mode::Record::Retained(name, value),
        _ => mode::Record::Counted(len),
    }
}

fn read_indexed<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    name: Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M,
) -> Result<stages::Ready, M::Error> {
    let context = Literal::new(&table, budget, mode::Index::Indexed);
    let (path, context) = match name {
        Name::Literal(encoded) => {
            let insert = match table.begin() {
                stages::Begin::Name(mut decoder) => {
                    match payload::store(decoder.writer(), encoded)? {
                        payload::Outcome::Stored => stages::Begin::Name(decoder),
                        payload::Outcome::Overflow => stages::Begin::Omitted(decoder.discard()),
                    }
                }
                stages::Begin::Omitted(decoder) => stages::Begin::Omitted(decoder),
            };
            match insert {
                stages::Begin::Name(decoder) => {
                    let (decoder, next) = literal::staged_name(decoder, context, sink)?;
                    (Path::Staged(decoder), next)
                }
                stages::Begin::Omitted(decoder) => {
                    let decoded =
                        encoded.decode_into(&mut core.name_scratch, context.retention::<M>().0)?;
                    let next = context.saved(core, decoded.len, decoded.retention, sink)?;
                    (Path::Ready(decoder), next)
                }
            }
        }
        Name::Indexed(index) => context.indexed(core, table, index, sink)?,
    };
    let path = match path {
        Path::Staged(mut decoder) => match payload::store(decoder.writer(), value)? {
            payload::Outcome::Stored => {
                return literal::staged_value::<M, A>(decoder, budget, context, sink);
            }
            payload::Outcome::Overflow => Path::Staged(decoder),
        },
        ready => ready,
    };
    let (name, limit) = match M::RETENTION {
        strings::Retention::Retained => {
            let name = match &path {
                Path::Staged(decoder) => Some(decoder.named()),
                Path::Ready(_) => match context.name {
                    strings::Retention::Retained => Some(block::Named::from(&core.name_scratch)),
                    strings::Retention::Counted => None,
                },
            };
            (name, context.limit::<M>())
        }
        strings::Retention::Counted => (None, limit::Limit(0)),
    };
    let value = match value.try_retain(&mut core.value_scratch, limit) {
        Ok(value) => value,
        Err(error) => return Err(M::failed(path, context.mode, sink, error.into())),
    };
    M::finish::<A>(context.mode, sink, budget, record(name, value))?;
    let mut table = match path {
        Path::Ready(table) => table,
        Path::Staged(decoder) => decoder.discard(),
    };
    table.edit().reject();
    Ok(table)
}

const _: () = {
    assert!(size_of::<usize>() >= size_of::<u64>());
    assert!(size_of::<Name<'_>>() <= 4 * size_of::<usize>());
};
