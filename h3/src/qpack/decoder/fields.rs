use core::marker::PhantomData;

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
    self, Literal,
    decoder::{Error, ingress, inputs, lines},
    identity::Identity,
};

fn subtract(left: usize, required: usize) -> Result<usize, Error> {
    left.checked_sub(required).ok_or(Error::FieldCapacity {
        available: left,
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
        name: Literal<'_, S>,
        value: Literal<'_, S>,
        indexing: Indexing,
    ) -> Result<(), Error> {
        let budget = subtract(self.remaining, 32)?;
        let mut field = self.fields.try_field()?;
        let limit = name.write_to(&mut field, budget)?;
        self.remaining = value.write_to(&mut field, limit)?;
        Ok(field.finish(budget - limit, indexing)?)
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
    Literal(Literal<'a, S>),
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
            state: <P::State<C> as complete::Sink<P, C>>::new(kind, connect, block::Version::Three),
            writer,
            scratch,
            remaining: left,
            identity,
        })
    }

    pub(crate) fn decode<'source, A: rules::Push, I: inputs::Input<'source>>(
        &mut self,
        plan: inputs::DecodePlan<I>,
        scratch: &mut Scratch,
        encoder: &ingress::State,
    ) -> Result<(), Error> {
        let (input, required, base) = plan.into_parts();
        let lines = lines::Lines {
            input,
            base,
            output: lines::Fields::<P, A, C> {
                output: self,
                scratch,
                push: PhantomData,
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
        scratch: &mut Scratch,
        name: Name<'_, S>,
        value: Literal<'_, S>,
        indexing: Indexing,
    ) -> Result<(), Error> {
        let budget = subtract(self.remaining, 32)?;
        let (name, limit) = match name {
            Name::Known(name) => (name, subtract(budget, name.span().len())?),
            Name::Literal(name) => name.retained(&mut scratch.name, budget)?,
        };
        let decision = <P::State<C> as complete::Sink<P, C>>::select(&mut self.state, name);
        self.remaining = match (decision, self.identity.as_deref_mut()) {
            (decode::Indexed::Skip, None) => {
                let (left, valid) = value.validate(limit)?;
                rules::Validate::value(&mut self.state, valid);
                left
            }
            (decision, identity) => {
                let (value, left): (block::Valued<'_>, _) =
                    value.retained(&mut scratch.value, limit)?;
                if let Some(identity) = identity {
                    identity.try_field(name.span(), value.span())?;
                }
                rules::Validate::value(&mut self.state, value.validation());
                if let decode::Indexed::Buffered(rule) = decision {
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
                }
                left
            }
        };
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Scratch {
    name: buffer::Buffer<block::Scan>,
    value: buffer::Buffer<block::Value>,
}

const _: () = {
    assert!(core::mem::size_of::<RawOutput<'static>>() == 2 * core::mem::size_of::<usize>());
    assert!(
        size_of::<Scratch>()
            == size_of::<buffer::Buffer<block::Scan>>() + size_of::<buffer::Buffer<block::Value>>()
    );
};
