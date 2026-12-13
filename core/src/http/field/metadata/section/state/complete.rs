use core::convert::Infallible;

use lower::plain;
use o3::buffer::pool;
use state::{
    Authority,
    decode::{Final, Indexed},
    fixed,
};

use crate::http::field::{
    self, head,
    metadata::{
        block, lower,
        map::record,
        packed::Decoded,
        section::{self, rules, state, storage},
    },
};

/// Complete fields preserve their selected rule without incremental staging.
pub trait Sink<P: section::Policy, C: block::Initial = block::Plan>:
    rules::Validate + Sized
{
    type Error: Into<lower::Error>;
    type Rejected: Into<lower::Error>;
    type Rule: Copy;

    fn new(kind: block::Kind, connect: block::Connect, version: block::Version) -> Self;
    fn select(&mut self, name: block::Named<'_>) -> Indexed<Self::Rule>;
    fn push<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        rule: Self::Rule,
        name: record::Span<'_>,
        value: block::Valued<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected>;
    fn finish(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Self::Error>;
}

impl<P: rules::Plan, C: block::Initial> Sink<P, C> for state::Decoder<P, C> {
    type Error = lower::Error;
    type Rejected = lower::Error;
    type Rule = rules::Decision<P::Inspect>;

    fn new(kind: block::Kind, connect: block::Connect, version: block::Version) -> Self {
        Self {
            core: state::Core::new(kind, connect, version),
            policy: P::default(),
        }
    }

    fn select(&mut self, name: block::Named<'_>) -> Indexed<Self::Rule> {
        match self.decide(name.span(), name.proof()) {
            rules::Decision::Skip => Indexed::Skip,
            rule => Indexed::Buffered(rule),
        }
    }

    fn push<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        rule: Self::Rule,
        name: record::Span<'_>,
        value: block::Valued<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected> {
        lower::push::<P, A>(
            self,
            &mut writer.lease,
            scratch,
            rule,
            name,
            value,
            indexing,
        )
    }

    fn finish(
        mut self,
        mut writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, lower::Error> {
        let outcome = 'seal: {
            if let Some(saved) = self
                .core
                .authority
                .as_ref()
                .first()
                .and_then(Authority::staged)
            {
                let Some(value) = scratch.authority().get(saved) else {
                    self.core.control.reject();
                    scratch.clear();
                    break 'seal block::Outcome::Rejected(self.core.control.validation());
                };
                let mut outcome = C::finish(&self.core.control);
                if matches!(outcome, block::Outcome::Initial(control) if control.is_connect()) {
                    let tag = storage::Tag::AUTHORITY;
                    let len = value.len();
                    let prefix = tag
                        .prefix_with(len, scratch.indexing)
                        .ok_or(lower::Error::Prefix(tag, len))?;
                    let lease = writer.lease.reset();
                    let append = pool::Append::try_prefixed(lease, prefix, [value])
                        .map_err(lower::Error::Write)?;
                    append.commit();
                    let end = lease.len();
                    let status = P::commit(rules::Commit::new(
                        &mut self.policy,
                        tag,
                        end - len..end,
                        lease,
                    ));
                    self.core.value(status);
                    let check = self.core.control.validation();
                    if check != block::Validation::Valid {
                        outcome = block::Outcome::Rejected(check);
                    }
                }
                scratch.clear();
                break 'seal outcome;
            }
            C::finish(&self.core.control)
        };
        Ok(Final::new(
            writer.finish(),
            self.policy.finish(),
            self.core.control.validation(),
            outcome,
            self.core.control.framing(),
        ))
    }
}

impl<P, C: block::Initial, S: rules::RawSelection, const N: usize> Sink<P, C> for fixed::Raw<C, S>
where
    P: section::Policy<Selection = S, Block = Decoded<pool::Span, N>>,
{
    type Error = Infallible;
    type Rejected = plain::Error;
    type Rule = head::Name;

    fn new(kind: block::Kind, connect: block::Connect, version: block::Version) -> Self {
        Self {
            core: state::Core::new(kind, connect, version),
            selection: S::default(),
        }
    }

    fn select(&mut self, name: block::Named<'_>) -> Indexed<Self::Rule> {
        match self.accept(name.proof()) {
            block::Validation::Valid => Indexed::Buffered(name.proof().head()),
            block::Validation::Malformed | block::Validation::RejectPush => Indexed::Skip,
        }
    }

    fn push<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
        known: Self::Rule,
        name: record::Span<'_>,
        value: block::Valued<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected> {
        let len = value.span().len();
        let (n1, n2) = name.parts();
        let (v1, v2) = value.span().parts();
        let append = writer.lease.storage.try_append(
            [n1, n2],
            [v1, v2],
            indexing == field::Indexing::Never,
        )?;
        if self.retain::<A>(known, name, value, append.as_slice(), scratch.authority())
            == rules::Retention::Retain
        {
            append.commit();
            if known == head::Name::Authority && self.core.control.is_request() {
                let end = writer.lease.storage.owner().len();
                self.core.record::<false>(end - len..end);
            }
        }
        Ok(())
    }

    fn finish(
        self,
        writer: storage::Writer<P::Block>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<P, C>, Infallible> {
        scratch.clear();
        let outcome = C::finish(&self.core.control);
        let sealed = outcome.validation();
        Ok(Final::new(
            writer.finish(),
            self.selection,
            sealed,
            outcome,
            self.core.control.framing(),
        ))
    }
}

impl<C: block::Initial> Sink<rules::Discard, C> for fixed::Discard<C> {
    type Error = Infallible;
    type Rejected = lower::Error;
    type Rule = fixed::Omit;

    fn new(kind: block::Kind, connect: block::Connect, version: block::Version) -> Self {
        Self {
            core: state::Core::new(kind, connect, version),
        }
    }

    fn select(&mut self, name: block::Named<'_>) -> Indexed<Self::Rule> {
        if self.accept(name.proof()) != block::Validation::Valid {
            return Indexed::Skip;
        }
        match self.route(name.proof()) {
            fixed::Omit::Skip => Indexed::Skip,
            rule => Indexed::Buffered(rule),
        }
    }

    fn push<A: rules::Push>(
        &mut self,
        writer: &mut storage::Writer<storage::Fields>,
        scratch: &mut storage::Scratch,
        rule: Self::Rule,
        _: record::Span<'_>,
        value: block::Valued<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected> {
        match rule {
            fixed::Omit::Authority => {
                let len = value.span().len();
                let tag = storage::Tag::AUTHORITY;
                let prefix = tag
                    .prefix_with(len, indexing)
                    .ok_or(lower::Error::Prefix(tag, len))?;
                let (first, second) = value.span().parts();
                let lease = writer.lease.reset();
                let append = pool::Append::try_prefixed(lease, prefix, [first, second])
                    .map_err(lower::Error::Write)?;
                if self.core.check::<A>(
                    head::Name::Authority,
                    value,
                    append.as_slice(),
                    scratch.authority(),
                ) == rules::Retention::Retain
                {
                    append.commit();
                    let end = lease.len();
                    self.core.record::<false>(end - len..end);
                }
            }
            fixed::Omit::Discard(known) => {
                self.core.check::<A>(
                    known,
                    value,
                    writer.lease.owner().as_slice(),
                    scratch.authority(),
                );
            }
            fixed::Omit::Skip => {}
        }
        Ok(())
    }

    fn finish(
        self,
        mut writer: storage::Writer<storage::Fields>,
        scratch: &mut storage::Scratch,
    ) -> Result<Final<rules::Discard, C>, Infallible> {
        let outcome = C::finish(&self.core.control);
        if !matches!(outcome, block::Outcome::Initial(control) if control.is_connect()) {
            writer.lease.reset().truncate(0);
        }
        scratch.clear();
        Ok(Final::new(
            writer.finish(),
            (),
            outcome.validation(),
            outcome,
            self.core.control.framing(),
        ))
    }
}
