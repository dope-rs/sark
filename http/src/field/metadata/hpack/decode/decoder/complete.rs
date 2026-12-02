use crate::{
    field::metadata::{
        block::{self, buffer},
        section::rules,
        strings::Cursor,
    },
    payload::compress::dynamic::insert::stages,
};

use crate::field::metadata::hpack::decode::{
    self,
    decoder::{
        Core, kind,
        literal::{self, Path},
        lookup, payload,
    },
    limit, mode, strings,
};

pub(in crate::field::metadata::hpack::decode) enum Outcome<E> {
    Complete(stages::Ready),
    NeedMore(u8, stages::Ready),
    Failed(E),
}

pub(in crate::field::metadata::hpack::decode) fn run<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    mut table: stages::Ready,
    input: &mut &[u8],
    budget: &mut limit::Budget,
    sink: &mut M::Sink,
) -> Outcome<M::Error> {
    while let Some((first, rest)) = input.split_first() {
        let mut tail = *input;
        let parsed = match kind::Kind::parse(&mut tail) {
            Ok(parsed) => parsed,
            Err(decode::Error::NeedMore) => {
                *input = rest;
                return Outcome::NeedMore(*first, table);
            }
            Err(cause) => return Outcome::Failed(cause.into()),
        };
        let result = match parsed {
            kind::Kind::Indexed(index) => indexed::<M, A>(core, &table, index, budget, sink),
            kind::Kind::Literal { index, name, value } => {
                match read_literal::<M, A>(core, table, index, name, value, budget, sink) {
                    Ok(decoder) => {
                        table = decoder;
                        Ok(())
                    }
                    Err(cause) => return Outcome::Failed(cause),
                }
            }
            kind::Kind::Resize(size) => core
                .resize(&mut table, budget, size)
                .map_err(M::Error::from),
        };
        if let Err(cause) = result {
            return Outcome::Failed(cause);
        }
        *input = tail;
    }
    Outcome::Complete(table)
}

fn indexed<M: mode::Kind, A: rules::Push>(
    core: &Core,
    table: &stages::Ready,
    index: usize,
    budget: &mut limit::Budget,
    sink: &mut M::Sink,
) -> Result<(), M::Error> {
    core.field(budget)?;
    let field = lookup::get(table, index)?;
    M::field::<A>(sink, budget, field.name(), field.valued())
}

fn read_literal<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    index: mode::Index,
    name: kind::Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M::Sink,
) -> Result<stages::Ready, M::Error> {
    core.field(budget)?;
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
    name: kind::Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M::Sink,
) -> Result<stages::Ready, M::Error> {
    let context: limit::Literal<M> = literal::context(&table, budget, index);
    let (len, name) = match name {
        kind::Name::Literal(encoded) => {
            encoded.decode_named(&mut core.name_scratch, context.retention().option())?
        }
        kind::Name::Indexed(index) => {
            let field = lookup::get(&table, index.get())?;
            let name = match context.retention().admit(field.name().span().len()) {
                limit::Admission::Admitted => Some(field.name()),
                limit::Admission::Exceeded => None,
            };
            (field.name().span().len(), name)
        }
    };
    let mut context = context.begin(sink, name, len)?;
    let limit = context.limit();
    let result = match context.route() {
        mode::Route::Retain => value
            .decode_span(&mut core.value_scratch, limit.option())
            .map_err(M::Error::from),
        mode::Route::Count => value
            .decoded_len()
            .map(|decoded| (decoded.len, None))
            .map_err(M::Error::from),
        mode::Route::Validate => match value.validate() {
            Ok((decoded, valid)) => {
                M::validate(sink, valid);
                Ok((decoded.len, None))
            }
            Err(cause) => Err(cause.into()),
        },
        mode::Route::Direct(field) => {
            let mut string = Cursor::new(value.payload.len(), value.encoding);
            match M::string(field, sink, &mut string, value.payload) {
                Ok(()) => string
                    .finish()
                    .map(|len| (len, None))
                    .map_err(decode::Error::from)
                    .map_err(M::Error::from),
                Err(error) => Err(error),
            }
        }
        mode::Route::Scratch(field) => {
            let mut string = Cursor::new(value.payload.len(), value.encoding);
            match M::scratch_string(field, &mut string, value.payload) {
                Ok(()) => string
                    .finish()
                    .map(|len| (len, None))
                    .map_err(decode::Error::from)
                    .map_err(M::Error::from),
                Err(error) => Err(error),
            }
        }
    };
    let (len, value) = match result {
        Ok(value) => value,
        Err(error) => return Err(M::failed(table, context.mode, sink, error)),
    };
    M::finish::<A>(
        context.mode,
        sink,
        budget,
        mode::Field {
            name: name.unwrap_or(block::Named::from_slice(&[])),
            value: mode::Value::new(name.and(value), len),
        },
    )?;
    Ok(table)
}

fn read_indexed<M: mode::Kind, A: rules::Push>(
    core: &mut Core,
    table: stages::Ready,
    name: kind::Name<'_>,
    value: strings::Encoded<'_>,
    budget: &mut limit::Budget,
    sink: &mut M::Sink,
) -> Result<stages::Ready, M::Error> {
    let context: limit::Literal<M> = literal::context(&table, budget, mode::Index::Indexed);
    let (path, mut context) = match name {
        kind::Name::Literal(encoded) => {
            let insert = match table.begin() {
                stages::Begin::Name(mut decoder) => match payload::store(&mut decoder, encoded)? {
                    payload::Outcome::Stored => stages::Begin::Name(decoder),
                    payload::Outcome::Overflow => stages::Begin::Omitted(decoder.discard()),
                },
                stages::Begin::Omitted(decoder) => stages::Begin::Omitted(decoder),
            };
            match insert {
                stages::Begin::Name(decoder) => {
                    let (decoder, next) = literal::staged_name(decoder, context, sink)?;
                    (Path::Staged(decoder), next)
                }
                stages::Begin::Omitted(decoder) => {
                    let decoded = encoded
                        .decode_into(&mut core.name_scratch, context.retention().option())?;
                    let (decoder, next) = literal::name(
                        core,
                        decoder,
                        context,
                        decoded.len,
                        decoded.retention,
                        sink,
                    )?;
                    (Path::Ready(decoder), next)
                }
            }
        }
        kind::Name::Indexed(index) => {
            let (path, decoded) = literal::indexed(core, table, index, context.retention())?;
            let name = path.name(core, decoded.retention)?;
            let context = context.begin(sink, name, decoded.len)?;
            (path, context)
        }
    };
    let decoder = match path {
        Path::Ready(decoder) => decoder,
        Path::Staged(mut decoder) => match payload::store(&mut decoder, value)? {
            payload::Outcome::Stored => {
                return literal::staged_value::<M, A>(decoder, budget, context, sink);
            }
            payload::Outcome::Overflow => {
                core.name_scratch.clear();
                if matches!(context.route(), mode::Route::Retain) {
                    let name = decoder.named().map_err(decode::Error::from)?;
                    core.name_scratch
                        .copy_from(name)
                        .map_err(decode::Error::Allocation)?;
                }
                decoder.discard()
            }
        },
    };
    let decoded = match decode_value::<M>(&mut context, sink, value, &mut core.value_scratch) {
        Ok(decoded) => decoded,
        Err(error) => return Err(M::failed(decoder, context.mode, sink, error)),
    };
    literal::value::<M, A>(
        core,
        decoder,
        budget,
        context,
        decoded.len,
        decoded.retention,
        sink,
    )
}

fn decode_value<M: mode::Kind>(
    context: &mut limit::Named<M>,
    sink: &mut M::Sink,
    input: strings::Encoded<'_>,
    buf: &mut buffer::Values,
) -> Result<strings::Decoded, M::Error> {
    let limit = context.limit();
    match context.route() {
        mode::Route::Retain => input
            .decode_into(buf, limit.option())
            .map_err(M::Error::from),
        mode::Route::Count => input.decode_into(buf, Some(0)).map_err(M::Error::from),
        mode::Route::Validate => {
            let (decoded, valid) = input.validate()?;
            M::validate(sink, valid);
            Ok(decoded)
        }
        mode::Route::Direct(field) => {
            let mut string = Cursor::new(input.payload.len(), input.encoding);
            M::string(field, sink, &mut string, input.payload)?;
            let len = string.finish().map_err(decode::Error::from)?;
            Ok(strings::Decoded {
                len,
                retention: strings::Retention::Counted,
            })
        }
        mode::Route::Scratch(field) => {
            let mut string = Cursor::new(input.payload.len(), input.encoding);
            M::scratch_string(field, &mut string, input.payload)?;
            let len = string.finish().map_err(decode::Error::from)?;
            Ok(strings::Decoded {
                len,
                retention: strings::Retention::Counted,
            })
        }
    }
}

const _: () = assert!(core::mem::size_of::<usize>() >= core::mem::size_of::<u64>());
