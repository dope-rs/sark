use core::convert::Infallible;

use lower::plain;
use o3::buffer::pool;
use state::{
    decode::{Final, Indexed},
    fixed,
    range::{Authority, Stage},
};

use crate::field::{
    self, head,
    metadata::{
        block, lower,
        map::record,
        packed::prefix::Prefix,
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
        value: record::Span<'_>,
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
        value: record::Span<'_>,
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
            match self.core.authority.stage() {
                Stage::Absent | Stage::Retained => {}
                Stage::Staged(saved) => {
                    let Some(value) = scratch.authority().get(saved.range()) else {
                        self.core.control.reject();
                        scratch.clear();
                        break 'seal block::Outcome::Rejected(self.core.control.validation());
                    };
                    let mut outcome = C::finish(&self.core.control);
                    if matches!(outcome, block::Outcome::Initial(control) if control.is_connect()) {
                        let prefix = storage::Tag::AUTHORITY
                            .prefix_with(value.len(), scratch.indexing)
                            .ok_or(lower::Error::Prefix(storage::Tag::AUTHORITY, value.len()))?;
                        let start = writer.lease.len();
                        let append = pool::Append::try_prefixed(&mut writer.lease, prefix, [value])
                            .map_err(lower::Error::Write)?;
                        let value_at = start + storage::Tag::PREFIX_LEN;
                        append.commit();
                        let value = value_at..writer.lease.len();
                        let status = P::commit(rules::Commit::new(
                            &mut self.policy,
                            storage::Tag::AUTHORITY,
                            value.clone(),
                            &writer.lease,
                        ));
                        self.core.value(status);
                        self.core.record(value);
                        let check = self.core.control.validation();
                        if check != block::Validation::Valid {
                            outcome = block::Outcome::Rejected(check);
                        }
                    } else {
                        self.core.authority = Authority::absent();
                    }
                    scratch.clear();
                    break 'seal outcome;
                }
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

impl<P, C: block::Initial, S: rules::RawSelection> Sink<P, C> for fixed::Raw<C, S>
where
    P: section::Policy<Selection = S, Block: storage::Block<Format = storage::Raw>>,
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
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected> {
        let name_len = name.len();
        let len = value.len();
        let prefix = Prefix::try_new(name_len, len, indexing)?.into_bytes();
        let start = writer.lease.len();
        let shape = [start, name_len, len];
        let at = start
            .checked_add(Prefix::LEN)
            .and_then(|pos| pos.checked_add(name_len))
            .ok_or(plain::Error::Layout(shape))?;
        let end = at.checked_add(len).ok_or(plain::Error::Layout(shape))?;
        let (n1, n2) = name.parts();
        let (v1, v2) = value.parts();
        let append = pool::Append::try_prefixed(&mut writer.lease, prefix, [n1, n2, v1, v2])
            .map_err(plain::Error::Write)?;
        let field = record::View::new(name, value).with_index(indexing);
        if self.retain::<A>(known, field, append.as_slice(), scratch.authority())
            == rules::Retention::Retain
        {
            append.commit();
            if known == head::Name::Authority && self.core.control.is_request() {
                self.core.record(at..end);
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
        name: record::Span<'_>,
        value: record::Span<'_>,
        indexing: field::Indexing,
    ) -> Result<(), Self::Rejected> {
        let field = record::View::new(name, value).with_index(indexing);
        match rule {
            fixed::Omit::Authority => {
                let start = writer.lease.len();
                let len = value.len();
                let tag = storage::Tag::AUTHORITY;
                let prefix = tag
                    .prefix_with(len, indexing)
                    .ok_or(lower::Error::Prefix(tag, len))?;
                let shape = [start, name.len(), len];
                let at = start
                    .checked_add(prefix.len())
                    .ok_or(lower::Error::Layout(shape))?;
                let end = at.checked_add(len).ok_or(lower::Error::Layout(shape))?;
                let (first, second) = value.parts();
                let append = pool::Append::try_prefixed(&mut writer.lease, prefix, [first, second])
                    .map_err(lower::Error::Write)?;
                if self.core.check::<A>(
                    head::Name::Authority,
                    field,
                    append.as_slice(),
                    scratch.authority(),
                ) == rules::Retention::Retain
                {
                    append.commit();
                    self.core.record(at..end);
                }
            }
            fixed::Omit::Discard(known) => {
                self.core
                    .check::<A>(known, field, writer.lease.as_slice(), scratch.authority());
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
            writer.lease.truncate(0);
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
