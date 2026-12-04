use core::convert::Infallible;

use super::Final;
use crate::field::metadata::hpack::decode::mode::store::FieldState;
use crate::field::{
    self, head,
    metadata::{
        block, lower,
        lower::{scratch::Scratch, tagged::Tagged},
        map::record,
        section::{
            self, rules,
            state::{self, fixed},
            storage,
        },
        strings,
    },
};

pub trait Sink<P: section::Policy, C: block::Initial>: rules::Validate + Sized {
    type Error: Into<lower::Error>;
    type Rule: Copy;
    type Direct;
    type Scratch;

    fn h2(kind: block::Kind, connect: block::Connect) -> Self;
    fn begin(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Result<FieldState<Self::Rule, Self::Direct, Self::Scratch>, lower::Error>;
    fn indexed(
        &mut self,
        name: block::Named<'_>,
    ) -> FieldState<Self::Rule, Self::Direct, Self::Scratch>;
    fn field<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        rule: Self::Rule,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), lower::Error>;
    fn string(
        field: &mut Self::Direct,
        writer: &mut storage::Writer<P::Block>,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError>;
    fn scratch_string(
        field: &mut Self::Scratch,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError>;
    fn finish_direct<A: rules::Push>(
        &mut self,
        field: Self::Direct,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    );
    fn finish_scratch<A: rules::Push>(
        &mut self,
        field: Self::Scratch,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    );
    fn rollback_direct(field: Self::Direct, writer: &mut storage::Writer<P::Block>);
    fn rollback_scratch(field: Self::Scratch, scratch: &mut storage::Scratch);
    fn seal(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Self::Error>;
}

impl<P: rules::Plan, C: block::Initial> Sink<P, C> for state::Decoder<P, C> {
    type Error = lower::Error;
    type Rule = rules::Decision<P::Inspect>;
    type Direct = Tagged;
    type Scratch = Scratch;

    fn h2(kind: block::Kind, connect: block::Connect) -> Self {
        Self {
            core: state::Core::new(kind, connect, block::Version::Two),
            policy: P::default(),
        }
    }

    fn begin(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Result<FieldState<Self::Rule, Tagged, Scratch>, lower::Error> {
        let known = name.proof().head();
        let mut next = self.core.control;
        let check = next.accept_name(known);
        let start = match self.decision(name.span(), known, next, check) {
            rules::Decision::Tagged(known, tag) => {
                FieldState::PlainDirect(Tagged::begin(&mut writer.lease, known, tag, indexing)?)
            }
            rules::Decision::Scratch => FieldState::PlainScratch(Scratch::begin(scratch, indexing)),
            rules::Decision::Skip => FieldState::PlainSkip,
            rule => FieldState::PlainBuffered(rule),
        };
        self.core.control = next;
        Ok(start)
    }

    fn indexed(&mut self, name: block::Named<'_>) -> FieldState<Self::Rule, Tagged, Scratch> {
        match self.decide(name.span(), name.proof()) {
            rules::Decision::Skip => FieldState::IndexedSkip,
            rule => FieldState::IndexedBuffered(rule),
        }
    }

    fn field<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        rule: Self::Rule,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), lower::Error> {
        self.push::<A>(&mut writer.lease, scratch, rule, name, value, indexing)
    }

    fn string(
        field: &mut Tagged,
        writer: &mut storage::Writer<P::Block>,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        field.try_string(&mut writer.lease, cursor, input)
    }

    fn scratch_string(
        field: &mut Scratch,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        field.try_string(cursor, input)
    }

    fn finish_direct<A: rules::Push>(
        &mut self,
        field: Tagged,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) {
        field.finish::<P, A, C>(&mut writer.lease, scratch, self);
    }

    fn finish_scratch<A: rules::Push>(
        &mut self,
        field: Scratch,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) {
        field.finish::<P, A, C>(&mut writer.lease, scratch, self);
    }

    fn rollback_direct(field: Tagged, writer: &mut storage::Writer<P::Block>) {
        field.rollback(&mut writer.lease);
    }

    fn rollback_scratch(field: Scratch, scratch: &mut storage::Scratch) {
        field.rollback(scratch);
    }

    fn seal(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, lower::Error> {
        self.finish_fields(writer, scratch)
    }
}

impl<P, C: block::Initial, S: rules::RawSelection> Sink<P, C> for fixed::Raw<C, S>
where
    P: section::Policy<Selection = S, Block: storage::Block<Format = storage::Raw>>,
{
    type Error = Infallible;
    type Rule = head::Name;
    type Direct = Infallible;
    type Scratch = Infallible;

    fn h2(kind: block::Kind, connect: block::Connect) -> Self {
        Self::h2(kind, connect)
    }

    fn begin(
        &mut self,
        _: &mut storage::Writer<P::Block>,
        _: &mut storage::Scratch,
        name: block::Named<'_>,
        _: field::Indexing,
    ) -> Result<FieldState<head::Name, Infallible, Infallible>, lower::Error> {
        Ok(if self.accept(name.proof()) == block::Validation::Valid {
            FieldState::PlainBuffered(name.proof().head())
        } else {
            FieldState::PlainSkip
        })
    }

    fn indexed(
        &mut self,
        name: block::Named<'_>,
    ) -> FieldState<head::Name, Infallible, Infallible> {
        if self.accept(name.proof()) == block::Validation::Valid {
            FieldState::IndexedBuffered(name.proof().head())
        } else {
            FieldState::IndexedSkip
        }
    }

    fn field<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        known: head::Name,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), lower::Error> {
        self.push_field::<A>(&mut writer.lease, scratch, known, name, value, indexing)?;
        Ok(())
    }

    fn string(
        field: &mut Infallible,
        _: &mut storage::Writer<P::Block>,
        _: &mut strings::Cursor,
        _: &[u8],
    ) -> Result<(), lower::StringError> {
        match *field {}
    }

    fn scratch_string(
        field: &mut Infallible,
        _: &mut strings::Cursor,
        _: &[u8],
    ) -> Result<(), lower::StringError> {
        match *field {}
    }

    fn finish_direct<A: rules::Push>(
        &mut self,
        field: Infallible,
        _: &mut storage::Writer<P::Block>,
        _: &mut storage::Scratch,
    ) {
        match field {}
    }

    fn finish_scratch<A: rules::Push>(
        &mut self,
        field: Infallible,
        _: &mut storage::Writer<P::Block>,
        _: &mut storage::Scratch,
    ) {
        match field {}
    }

    fn rollback_direct(field: Infallible, _: &mut storage::Writer<P::Block>) {
        match field {}
    }
    fn rollback_scratch(field: Infallible, _: &mut storage::Scratch) {
        match field {}
    }

    fn seal(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Infallible> {
        scratch.clear();
        let outcome = C::finish(self.core.control);
        Ok(Final::new(
            writer.finish(),
            self.selection,
            block::Validation::Valid,
            outcome,
            self.core.control.framing(),
        ))
    }
}

impl<C: block::Initial> Sink<rules::Discard, C> for fixed::Discard<C> {
    type Error = Infallible;
    type Rule = fixed::Omit;
    type Direct = Tagged;
    type Scratch = Infallible;

    fn h2(kind: block::Kind, connect: block::Connect) -> Self {
        Self {
            core: state::Core::new(kind, connect, block::Version::Two),
        }
    }

    fn begin(
        &mut self,
        writer: &mut storage::Writer<storage::Fields>,
        _: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Result<FieldState<fixed::Omit, Tagged, Infallible>, lower::Error> {
        let rule = self.route(name.proof());
        let mut next = self.core.control;
        let check = next.accept_name(name.proof().head());
        let start = match (check, rule) {
            (block::Validation::Valid, fixed::Omit::Authority) => {
                FieldState::PlainDirect(Tagged::begin(
                    &mut writer.lease,
                    head::Name::Authority,
                    storage::Tag::AUTHORITY,
                    indexing,
                )?)
            }
            (block::Validation::Valid, fixed::Omit::Discard(known)) => {
                FieldState::PlainBuffered(fixed::Omit::Discard(known))
            }
            _ => FieldState::PlainSkip,
        };
        self.core.control = next;
        Ok(start)
    }

    fn indexed(&mut self, name: block::Named<'_>) -> FieldState<fixed::Omit, Tagged, Infallible> {
        if self.accept(name.proof()) != block::Validation::Valid {
            return FieldState::IndexedSkip;
        }
        match self.route(name.proof()) {
            fixed::Omit::Skip => FieldState::IndexedSkip,
            rule => FieldState::IndexedBuffered(rule),
        }
    }

    fn field<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<storage::Fields>,
        scratch: &mut storage::Scratch,
        rule: fixed::Omit,
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), lower::Error> {
        match rule {
            fixed::Omit::Authority => {
                self.push_authority::<A>(&mut writer.lease, scratch, name, value, indexing)?
            }
            fixed::Omit::Discard(known) => {
                self.retain::<A>(
                    known,
                    record::View::new(name, value).with_index(indexing),
                    writer.lease.as_slice(),
                    scratch.authority(),
                );
            }
            fixed::Omit::Skip => {}
        }
        Ok(())
    }

    fn string(
        field: &mut Tagged,
        writer: &mut storage::Writer<storage::Fields>,
        cursor: &mut strings::Cursor,
        input: &[u8],
    ) -> Result<(), lower::StringError> {
        field.try_string(&mut writer.lease, cursor, input)
    }

    fn scratch_string(
        field: &mut Infallible,
        _: &mut strings::Cursor,
        _: &[u8],
    ) -> Result<(), lower::StringError> {
        match *field {}
    }

    fn finish_direct<A: rules::Push>(
        &mut self,
        field: Tagged,
        writer: &mut storage::Writer<storage::Fields>,
        scratch: &mut storage::Scratch,
    ) {
        field.omit::<A, C>(&mut writer.lease, scratch, self);
    }

    fn finish_scratch<A: rules::Push>(
        &mut self,
        field: Infallible,
        _: &mut storage::Writer<storage::Fields>,
        _: &mut storage::Scratch,
    ) {
        match field {}
    }

    fn rollback_direct(field: Tagged, writer: &mut storage::Writer<storage::Fields>) {
        field.rollback(&mut writer.lease);
    }
    fn rollback_scratch(field: Infallible, _: &mut storage::Scratch) {
        match field {}
    }

    fn seal(
        self,
        writer: storage::Writer<storage::Fields>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<rules::Discard, C>, Infallible> {
        Ok(self.finish_fields(writer, scratch))
    }
}
