use o3::buffer::{pool, write};
use sark_http::field::{
    Indexing,
    metadata::{
        block,
        block::buffer,
        lower,
        map::record,
        packed::Decoded,
        section::{
            rules,
            state::{complete, decode},
            storage,
        },
    },
};

use crate::qpack::{
    self,
    decoder::{Error, ingress, inputs, lines},
    identity::Identity,
    literal,
};

fn subtract(available: usize, required: usize) -> Result<usize, Error> {
    available.checked_sub(required).ok_or(Error::FieldCapacity {
        available,
        required,
    })
}

pub(super) struct RawOutput<'a> {
    fields: &'a mut storage::Writer<Decoded>,
    remaining: usize,
}

impl<'a> RawOutput<'a> {
    pub(super) fn new(fields: &'a mut storage::Writer<Decoded>, left: usize) -> Self {
        Self {
            fields,
            remaining: left,
        }
    }

    pub(super) fn push<S: crate::Source + ?Sized>(
        &mut self,
        name: literal::Literal<'_, S>,
        value: literal::Literal<'_, S>,
        indexing: Indexing,
    ) -> Result<(), Error> {
        let budget = subtract(self.remaining, 32)?;
        let mut field = self.fields.try_field()?;
        let name_len = name.write_to(&mut field, budget)?;
        let limit = subtract(budget, name_len)?;
        let data_len = value.write_to(&mut field, limit)?;
        self.remaining = subtract(limit, data_len)?;
        Ok(field.finish(name_len, indexing)?)
    }

    pub(super) fn push_proven(
        &mut self,
        name: record::Span<'_>,
        value: record::Span<'_>,
    ) -> Result<(), Error> {
        let limit = subtract(subtract(self.remaining, 32)?, name.len())?;
        self.remaining = subtract(limit, value.len())?;
        let mut field = self.fields.try_field()?;
        let (name_a, name_b) = name.parts();
        write::Sink::write_slice(&mut field, name_a)?;
        write::Sink::write_slice(&mut field, name_b)?;
        let (value_a, value_b) = value.parts();
        write::Sink::write_slice(&mut field, value_a)?;
        write::Sink::write_slice(&mut field, value_b)?;
        Ok(field.finish(name.len(), Indexing::Allowed)?)
    }
}

pub(crate) struct FieldOutput<'a, P: rules::Policy, C: block::Initial> {
    state: P::State<C>,
    writer: storage::Writer<P::Block>,
    scratch: &'a mut storage::Scratch,
    remaining: usize,
    identity: Option<&'a mut Identity>,
}

pub(super) enum Name<'a, S: crate::Source + ?Sized> {
    Known(block::Named<'a>),
    Literal(literal::Literal<'a, S>),
}

impl<'a, P: rules::Policy, C: block::Initial> FieldOutput<'a, P, C> {
    pub(crate) fn try_new(
        pool: &mut pool::Growing,
        scratch: &'a mut storage::Scratch,
        kind: block::Kind,
        connect: block::Connect,
        left: usize,
        identity: Option<&'a mut Identity>,
    ) -> Result<Self, Error> {
        let lease = pool.try_acquire()?.ok_or(Error::PoolEmpty)?;
        let writer =
            storage::Writer::try_new(lease).map_err(|cause| lower::Error::Capacity { cause })?;
        scratch.clear();
        Ok(Self {
            state: <P::State<C> as complete::Sink<P, C>>::h3(kind, connect),
            writer,
            scratch,
            remaining: left,
            identity,
        })
    }

    pub(crate) fn decode<'source, A: rules::Push, I: inputs::Input<'source>>(
        &mut self,
        plan: inputs::DecodePlan<I>,
        name: &mut buffer::Names,
        value: &mut buffer::Values,
        encoder: &ingress::State,
    ) -> Result<(), Error> {
        let (input, required, base) = plan.into_parts();
        let mut scratch = Scratch::new(name, value);
        let lines = lines::Lines {
            input,
            base,
            output: lines::Fields::<P, A, C> {
                output: self,
                scratch: &mut scratch,
                push: core::marker::PhantomData,
            },
        };
        match required {
            qpack::Requirement::Static => lines.decode(lines::Static),
            qpack::Requirement::Dynamic(required) => {
                lines.decode(lines::Dynamic::new(&encoder.table(), required))
            }
        }
    }

    pub(crate) fn finish(self) -> Result<decode::Final<P, C>, Error> {
        <P::State<C> as complete::Sink<P, C>>::finish(self.state, self.writer, self.scratch)
            .map_err(Into::<lower::Error>::into)
            .map_err(Into::into)
    }

    /// Lowers an already materialized static or dynamic table entry directly.
    /// Indexed fields never acquire `Literal` wrappers and never pass through
    /// the classification branch used by wire literal names.
    pub(super) fn push_proven<A: rules::Push>(
        &mut self,
        name: block::Named<'_>,
        value: block::Valued<'_>,
    ) -> Result<(), Error> {
        let limit = subtract(subtract(self.remaining, 32)?, name.span().len())?;
        let left = subtract(limit, value.span().len())?;
        if let Some(identity) = &mut self.identity {
            identity.try_field(name.span(), value.span())?;
        }
        let decision = <P::State<C> as complete::Sink<P, C>>::select(&mut self.state, name);
        rules::Validate::value(&mut self.state, value.validation());
        if let decode::Indexed::Buffered(rule) = decision {
            <P::State<C> as complete::Sink<P, C>>::push::<A>(
                &mut self.state,
                &mut self.writer,
                self.scratch,
                rule,
                name.span(),
                value.span(),
                Indexing::Allowed,
            )
            .map_err(Into::<lower::Error>::into)?;
        }
        self.remaining = left;
        Ok(())
    }

    pub(super) fn push<A: rules::Push, S: crate::Source + ?Sized>(
        &mut self,
        scratch: &mut Scratch<'_>,
        name: Name<'_, S>,
        value: literal::Literal<'_, S>,
        indexing: Indexing,
    ) -> Result<(), Error> {
        let budget = subtract(self.remaining, 32)?;
        let (name, limit) = match name {
            Name::Known(name) => (name, subtract(budget, name.span().len())?),
            Name::Literal(name) => name.decode_name(&mut *scratch.name, budget)?,
        };
        let decision = <P::State<C> as complete::Sink<P, C>>::select(&mut self.state, name);
        match decision {
            decode::Indexed::Skip => {
                let left = if let Some(identity) = &mut self.identity {
                    let (value, left) = value.decode_into(&mut *scratch.value, limit)?;
                    identity.try_field(name.span(), value.span())?;
                    rules::Validate::value(&mut self.state, value.validation());
                    left
                } else {
                    let (len, valid) = value.validate(limit)?;
                    rules::Validate::value(&mut self.state, valid);
                    subtract(limit, len)?
                };
                self.remaining = left;
            }
            decode::Indexed::Buffered(rule) => {
                let (value, left) = value.decode_into(&mut *scratch.value, limit)?;
                if let Some(identity) = &mut self.identity {
                    identity.try_field(name.span(), value.span())?;
                }
                rules::Validate::value(&mut self.state, value.validation());
                <P::State<C> as complete::Sink<P, C>>::push::<A>(
                    &mut self.state,
                    &mut self.writer,
                    self.scratch,
                    rule,
                    name.span(),
                    value.span(),
                    indexing,
                )
                .map_err(Into::<lower::Error>::into)?;
                self.remaining = left;
            }
        }
        Ok(())
    }
}

pub(super) struct Scratch<'a> {
    name: &'a mut buffer::Names,
    value: &'a mut buffer::Values,
}

impl<'a> Scratch<'a> {
    pub(super) fn new(name: &'a mut buffer::Names, value: &'a mut buffer::Values) -> Self {
        Self { name, value }
    }
}

const _: () = {
    assert!(core::mem::size_of::<RawOutput<'static>>() == 2 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Scratch<'static>>() == 2 * core::mem::size_of::<usize>());
};
