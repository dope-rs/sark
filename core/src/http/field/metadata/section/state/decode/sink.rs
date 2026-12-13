use core::convert::Infallible;

use o3::buffer::pool;

use crate::http::field::{
    self, head,
    metadata::{
        block,
        hpack::decode::mode::Mode,
        lower,
        lower::{scratch::Scratch, tagged::Tagged},
        packed::Decoded,
        section::{
            self, rules,
            state::{self, complete, decode::Final, fixed},
            storage,
        },
    },
};

type Begin<R, D, S> = Result<Mode<R, D, S>, lower::Error>;

pub trait Sink<P: section::Policy, C: block::Initial>: complete::Sink<P, C> {
    type Direct: lower::Commit<Self, <P::Block as storage::Block>::Format>;
    type Scratch: lower::Commit<Self, <P::Block as storage::Block>::Format>;

    fn begin(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Begin<Self::Rule, Self::Direct, Self::Scratch>;
    fn seal(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Self::Error> {
        self.finish(writer, scratch)
    }
}

impl<P: rules::Plan, C: block::Initial> Sink<P, C> for state::Decoder<P, C> {
    type Direct = Tagged;
    type Scratch = Scratch;

    fn begin(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Begin<Self::Rule, Tagged, Scratch> {
        let known = name.proof().head();
        let names = self.core.control.next_name(known);
        let start = match self.decision(name.span(), known, names.check) {
            rules::Decision::Tagged(known, tag) => {
                Mode::Direct(Tagged::begin(&mut writer.lease, known, tag, indexing)?)
            }
            rules::Decision::Scratch => Mode::Scratch(Scratch::begin(scratch, indexing)),
            rules::Decision::Skip => Mode::Validate,
            rule => Mode::Buffered(rule),
        };
        self.core.control.names = names;
        Ok(start)
    }
}

impl<P, C: block::Initial, S: rules::RawSelection, const N: usize> Sink<P, C> for fixed::Raw<C, S>
where
    P: section::Policy<Selection = S, Block = Decoded<pool::Span, N>>,
{
    type Direct = Infallible;
    type Scratch = Infallible;

    fn begin(
        &mut self,
        _: &mut storage::Writer<P::Block>,
        _: &mut storage::Scratch,
        name: block::Named<'_>,
        _: field::Indexing,
    ) -> Begin<head::Name, Infallible, Infallible> {
        Ok(if self.accept(name.proof()) == block::Validation::Valid {
            Mode::Buffered(name.proof().head())
        } else {
            Mode::Validate
        })
    }

    fn seal(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Infallible> {
        scratch.clear();
        let outcome = C::finish(&self.core.control);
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
    type Direct = Tagged;
    type Scratch = Infallible;

    fn begin(
        &mut self,
        writer: &mut storage::Writer<storage::Fields>,
        _: &mut storage::Scratch,
        name: block::Named<'_>,
        indexing: field::Indexing,
    ) -> Begin<fixed::Omit, Tagged, Infallible> {
        let rule = self.route(name.proof());
        let names = self.core.control.next_name(name.proof().head());
        let start = match (names.check, rule) {
            (block::Validation::Valid, fixed::Omit::Authority) => Mode::Direct(Tagged::begin(
                &mut writer.lease,
                head::Name::Authority,
                storage::Tag::AUTHORITY,
                indexing,
            )?),
            (block::Validation::Valid, fixed::Omit::Discard(known)) => {
                Mode::Buffered(fixed::Omit::Discard(known))
            }
            _ => Mode::Validate,
        };
        self.core.control.names = names;
        Ok(start)
    }
}
