use core::ops;

use crate::http::field::{
    head,
    metadata::{
        block,
        map::record,
        section::{rules, state},
    },
};

pub struct Raw<C: block::Initial = block::Plan, S = ()> {
    pub(super) core: state::Core<C>,
    pub(super) selection: S,
}

pub struct Discard<C: block::Initial = block::Plan> {
    pub(super) core: state::Core<C>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Omit {
    Authority,
    Discard(head::Name),
    Skip,
}

impl<C: block::Initial, S: rules::RawSelection> Raw<C, S> {
    #[doc(hidden)]
    pub(super) fn accept(&mut self, proof: block::Name) -> block::Validation {
        self.core.control.accept_name(proof.head())
    }

    #[doc(hidden)]
    pub(in crate::http::field::metadata) fn retain<A: rules::Push>(
        &mut self,
        known: head::Name,
        name: record::Span<'_>,
        value: block::Valued<'_>,
        retained: &[u8],
        scratch: &[u8],
    ) -> rules::Retention {
        let keep = self.core.check::<A>(known, value, retained, scratch);
        if let Some(media) = S::CONTENT_TYPE
            && known == head::Name::Regular
            && keep == rules::Retention::Retain
            && self.core.control.is_request()
            && self.selection != media.first
            && self.selection != media.later
            && name.is_equal(b"content-type")
        {
            self.selection = if !value.span().is_media(media.base) {
                media.other
            } else if self.selection == media.other {
                media.later
            } else {
                media.first
            };
        }
        keep
    }
}

impl<C: block::Initial> Discard<C> {
    #[doc(hidden)]
    pub(super) fn route(&self, proof: block::Name) -> Omit {
        let known = proof.head();
        if self.core.control.is_request() && known == head::Name::Authority {
            Omit::Authority
        } else if state::Core::<C>::is_checked(known) {
            Omit::Discard(known)
        } else {
            Omit::Skip
        }
    }

    #[doc(hidden)]
    pub(super) fn accept(&mut self, proof: block::Name) -> block::Validation {
        self.core.control.accept_name(proof.head())
    }

    #[doc(hidden)]
    pub(in crate::http::field::metadata) fn retain<A: rules::Push>(
        &mut self,
        known: head::Name,
        field: block::Valued<'_>,
        retained: &[u8],
        scratch: &[u8],
    ) -> rules::Retention {
        self.core.check::<A>(known, field, retained, scratch)
    }

    #[doc(hidden)]
    pub(in crate::http::field::metadata) fn store(&mut self, range: ops::Range<usize>) {
        self.core.record::<false>(range);
    }
}

const _: () = {
    assert!(size_of::<Raw<block::Plan>>() == size_of::<state::Core<block::Plan>>());
    assert!(size_of::<Raw<block::Response>>() == size_of::<state::Core<block::Response>>());
    assert!(size_of::<Discard<block::Plan>>() == size_of::<state::Core<block::Plan>>());
    assert!(size_of::<Discard<block::Response>>() == size_of::<state::Core<block::Response>>());
};

impl<C: block::Initial, S> rules::Validate for Raw<C, S> {
    fn value(&mut self, check: block::Validation) {
        self.core.value(check);
    }
}

impl<C: block::Initial> rules::Validate for Discard<C> {
    fn value(&mut self, check: block::Validation) {
        self.core.value(check);
    }
}
