use o3::buffer::{pool, write};
use sark_core::http::field::{
    Indexing,
    metadata::{
        block, lower,
        packed::Decoded,
        section::{
            rules,
            state::{complete::Sink, decode},
            storage,
        },
    },
};

use crate::qpack::{
    decoder::{
        Error,
        inputs::Input,
        lines::{self, Line, Name},
    },
    identity::Identity,
    literal::{self, Bytes as _},
    statics,
};

fn subtract(left: usize, required: usize) -> Result<usize, Error> {
    left.checked_sub(required).ok_or(Error::FieldCapacity {
        available: left,
        required,
    })
}

pub(super) fn raw<'a>(
    input: &mut impl Input,
    access: &impl lines::Access<'a>,
    fields: &mut storage::Writer<Decoded>,
    mut left: usize,
) -> Result<(), Error> {
    while let Some(first) = input.lead() {
        let line = lines::read(input, first, access)?;
        let budget = subtract(left, 32)?;
        match line {
            Line::Indexed(name, value) => {
                let name = name.span();
                let value = value.span();
                left = subtract(subtract(budget, name.len())?, value.len())?;
                let mut field = fields.try_field()?;
                let (name_a, name_b) = name.parts();
                write::Sink::write_slice(&mut field, name_a)?;
                write::Sink::write_slice(&mut field, name_b)?;
                let (value_a, value_b) = value.parts();
                write::Sink::write_slice(&mut field, value_a)?;
                write::Sink::write_slice(&mut field, value_b)?;
                field.finish(name.len(), Indexing::Allowed)?;
            }
            Line::Literal(name, value, indexing) => {
                let mut field = fields.try_field()?;
                let limit = match name {
                    Name::Known(name) => literal::write_name(name.span(), &mut field, budget)?,
                    Name::Literal(name) => name.write_to(&mut field, budget)?,
                };
                left = value.write_to(&mut field, limit)?;
                field.finish(budget - limit, indexing)?;
            }
        }
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Scratch {
    name: Vec<u8>,
    value: Vec<u8>,
    head: storage::Scratch,
}

pub(crate) struct Storage {
    pub(super) pool: pool::Growing,
    pub(super) limit: usize,
    pub(super) scratch: Scratch,
}

impl Storage {
    pub(crate) fn read_static<P: rules::Policy, A: rules::Push, C: block::Initial>(
        &mut self,
        input: &mut impl Input,
        kind: block::Kind,
        connect: block::Connect,
        identity: Option<&mut Identity>,
    ) -> Result<decode::Final<P, C>, Error> {
        let table = &statics::TABLE;
        match input.bounded(self.limit) {
            Some(mut bytes) => self.read::<P, A, C>(&mut bytes, table, kind, connect, identity),
            None => self.read::<P, A, C>(input, table, kind, connect, identity),
        }
    }

    pub(crate) fn read<'a, P: rules::Policy, A: rules::Push, C: block::Initial>(
        &mut self,
        input: &mut impl Input,
        access: &impl lines::Access<'a>,
        kind: block::Kind,
        connect: block::Connect,
        identity: Option<&mut Identity>,
    ) -> Result<decode::Final<P, C>, Error> {
        let lease = self.pool.try_acquire()?.ok_or(Error::PoolEmpty)?;
        self.scratch
            .read::<P, A, C, _>(input, access, (lease, self.limit), kind, connect, identity)
    }
}

impl Scratch {
    fn read<'a, P: rules::Policy, A: rules::Push, C: block::Initial, I: Input>(
        &mut self,
        input: &mut I,
        access: &impl lines::Access<'a>,
        (lease, mut left): (pool::Span, usize),
        kind: block::Kind,
        connect: block::Connect,
        mut identity: Option<&mut Identity>,
    ) -> Result<decode::Final<P, C>, Error> {
        let mut writer =
            storage::Writer::try_new(lease).map_err(|cause| lower::Error::Capacity { cause })?;
        self.head.clear();
        let mut state = <P::State<C> as Sink<P, C>>::new(kind, connect, block::Version::Three);
        while let Some(first) = input.lead() {
            let line = lines::read(input, first, access)?;
            let budget = if I::Bytes::TRACK {
                subtract(left, 32)?
            } else {
                left
            };
            let (name, value, decision, indexing) = match &line {
                Line::Indexed(name, value) => {
                    let span = name.span();
                    if I::Bytes::TRACK {
                        left = subtract(subtract(budget, span.len())?, value.span().len())?;
                    }
                    if let Some(id) = identity.as_deref_mut() {
                        id.try_field(span, value.span())?;
                    }
                    let rule = <P::State<C> as Sink<P, C>>::select(&mut state, *name);
                    (span, *value, rule, Indexing::Allowed)
                }
                Line::Literal(name, value, indexing) => {
                    let (span, limit, field) = match name {
                        Name::Known(name) if !I::Bytes::TRACK => (name.span(), budget, *name),
                        Name::Known(name) => {
                            let span = name.span();
                            (span, subtract(budget, span.len())?, *name)
                        }
                        Name::Literal(name) => {
                            let (span, rest) = name.retained(&mut self.name, budget)?;
                            (span, rest, block::Named::from(span))
                        }
                    };
                    let rule = <P::State<C> as Sink<P, C>>::select(&mut state, field);
                    if matches!(rule, decode::Indexed::Skip) && identity.is_none() {
                        let (rest, valid) = value.validate(limit)?;
                        left = rest;
                        rules::Validate::value(&mut state, valid);
                        continue;
                    }
                    let (bytes, rest) = value.retained(&mut self.value, limit)?;
                    let value = block::Valued::from(bytes);
                    left = rest;
                    if let Some(id) = identity.as_deref_mut() {
                        id.try_field(span, bytes)?;
                    }
                    (span, value, rule, *indexing)
                }
            };
            rules::Validate::value(&mut state, value.validation());
            if let decode::Indexed::Buffered(rule) = decision {
                <P::State<C> as Sink<P, C>>::push::<A>(
                    &mut state,
                    &mut writer,
                    &mut self.head,
                    rule,
                    name,
                    value,
                    indexing,
                )
                .map_err(Into::<lower::Error>::into)?;
            }
        }
        Ok(
            <P::State<C> as Sink<P, C>>::finish(state, writer, &mut self.head)
                .map_err(Into::<lower::Error>::into)?,
        )
    }
}

const _: () =
    assert!(size_of::<Scratch>() == 2 * size_of::<Vec<u8>>() + size_of::<storage::Scratch>());
