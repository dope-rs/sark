use core::ops;

pub mod complete;
#[doc(hidden)]
pub mod decode;
pub mod fixed;

use o3::buffer::pool;

use crate::{
    field::{
        head,
        metadata::{
            block,
            map::record,
            section::{self, rules},
        },
        scan,
    },
    request::{Target, query::Uri},
    uri::{self, path},
};

#[doc(hidden)]
pub struct Decoder<P: section::Policy, C: block::Initial = block::Plan> {
    core: Core<C>,
    policy: P,
}

struct Core<C: block::Initial> {
    control: block::Gate<C>,
    authority: C::Request<Authority>,
}

#[derive(Default)]
struct Authority {
    origin: Option<uri::Origin>,
    source: Source,
}

#[derive(Default)]
enum Source {
    #[default]
    Unstored,
    Retained(ops::Range<usize>),
    Staged(usize),
}

impl Authority {
    fn staged(&self) -> Option<ops::Range<usize>> {
        match &self.source {
            Source::Staged(len) => Some(0..*len),
            _ => None,
        }
    }

    fn matches(
        &self,
        incoming: &uri::Origin,
        value: record::Span<'_>,
        scheme: uri::Scheme,
        retained: &[u8],
        scratch: &[u8],
    ) -> bool {
        let saved = match &self.source {
            Source::Retained(range) => retained.get(range.clone()),
            Source::Staged(len) => scratch.get(..*len),
            Source::Unstored => return true,
        };
        self.origin
            .as_ref()
            .zip(saved)
            .is_some_and(|(origin, bytes)| origin.matches(bytes, incoming, value, scheme))
    }
}

impl<P: section::Policy, C: block::Initial> rules::Validate for Decoder<P, C> {
    fn value(&mut self, check: block::Validation) {
        self.core.value(check);
    }
}

impl<C: block::Initial> Core<C> {
    fn record<const STAGED: bool>(&mut self, range: ops::Range<usize>) {
        if let Some(saved) = self.authority.as_mut().first_mut() {
            saved.source = if STAGED {
                Source::Staged(range.end)
            } else {
                Source::Retained(range)
            };
        }
    }

    fn value(&mut self, check: block::Validation) {
        match check {
            block::Validation::Valid => {}
            block::Validation::Malformed => self.control.reject(),
            block::Validation::RejectPush => self.control.reject_push(),
        }
    }

    fn new(kind: block::Kind, connect: block::Connect, version: block::Version) -> Self {
        Self {
            control: block::Gate::new(kind, connect, version),
            authority: Default::default(),
        }
    }

    const fn is_checked(known: head::Name) -> bool {
        matches!(
            known,
            head::Name::Method
                | head::Name::Status
                | head::Name::Scheme
                | head::Name::Path
                | head::Name::Authority
                | head::Name::Protocol
                | head::Name::Host
                | head::Name::Te
                | head::Name::ContentLength
        )
    }

    fn is_te_list(value: &record::Span<'_>) -> bool {
        let mut matched = 0;
        for &byte in value.iter() {
            match byte {
                b',' if matched == 0 || matched == b"trailers".len() => matched = 0,
                b' ' | b'\t' if matched == 0 || matched == b"trailers".len() => {}
                _ if b"trailers"
                    .get(matched)
                    .is_some_and(|expected| expected.eq_ignore_ascii_case(&byte)) =>
                {
                    matched += 1;
                }
                _ => return false,
            }
        }
        matched == 0 || matched == b"trailers".len()
    }

    fn check_host(
        &mut self,
        value: record::Span<'_>,
        retained: &[u8],
        scratch: &[u8],
    ) -> block::Validation {
        match uri::Origin::parse(value, &mut None) {
            Ok(incoming)
                if self.authority.as_ref().first().is_none_or(|saved| {
                    saved.matches(incoming, value, self.control.scheme(), retained, scratch)
                }) =>
            {
                block::Validation::Valid
            }
            _ => block::Validation::Malformed,
        }
    }

    fn check<A: rules::Push>(
        &mut self,
        known: head::Name,
        field: block::Valued<'_>,
        retained: &[u8],
        scratch: &[u8],
    ) -> rules::Retention {
        if self.control.validation() != block::Validation::Valid {
            return rules::Retention::Discard;
        }
        let push = self.control.kind() == block::Kind::PushPromise;
        let value = field.span();
        let mut status = match known {
            head::Name::Host => self.check_host(value, retained, scratch),
            head::Name::Authority if self.control.is_request() => {
                if let Some(saved) = self.authority.as_mut().first_mut() {
                    self.control.authority(value, &mut saved.origin);
                }
                self.control.validation()
            }
            _ => self.control.admit(known, value, field.token),
        };
        if status == block::Validation::Valid {
            status = match known {
                head::Name::Scheme if push && !A::is_scheme(value) => block::Validation::RejectPush,
                head::Name::Authority if push && !A::is_authority(value) => {
                    block::Validation::RejectPush
                }
                head::Name::ContentLength if push && self.control.framing().length() != Some(0) => {
                    block::Validation::RejectPush
                }
                head::Name::Te if !value.is_equal(b"trailers") && !Self::is_te_list(&value) => {
                    block::Validation::Malformed
                }
                head::Name::Invalid
                | head::Name::Method
                | head::Name::Scheme
                | head::Name::Path
                | head::Name::Status
                | head::Name::Authority
                | head::Name::Protocol
                | head::Name::Host
                | head::Name::Connection
                | head::Name::ContentLength
                | head::Name::TransferEncoding
                | head::Name::Expect
                | head::Name::AcceptEncoding
                | head::Name::Te
                | head::Name::KeepAlive
                | head::Name::ProxyConnection
                | head::Name::Upgrade
                | head::Name::Regular => block::Validation::Valid,
            };
        }
        self.value(status);
        match status {
            block::Validation::Valid => rules::Retention::Retain,
            block::Validation::Malformed | block::Validation::RejectPush => {
                rules::Retention::Discard
            }
        }
    }
}

impl<P: rules::Plan, C: block::Initial> Decoder<P, C> {
    pub(in crate::field::metadata) fn decide(
        &mut self,
        name: record::Span<'_>,
        proof: block::Name,
    ) -> rules::Decision<P::Inspect> {
        let known = proof.head();
        let check = self.core.control.accept_name(known);
        self.decision(name, known, check)
    }

    fn decision(
        &mut self,
        name: record::Span<'_>,
        known: head::Name,
        check: block::Validation,
    ) -> rules::Decision<P::Inspect> {
        if check != block::Validation::Valid {
            return rules::Decision::Skip;
        }
        let action = P::disposition(rules::Candidate::new(&mut self.policy, name, known));
        match action {
            rules::Disposition::Discard
                if self.core.control.is_request() && known == head::Name::Authority =>
            {
                rules::Decision::Scratch
            }
            rules::Disposition::Discard if P::SKIP_DISCARDED && !Core::<C>::is_checked(known) => {
                rules::Decision::Skip
            }
            rules::Disposition::Discard => rules::Decision::Discard(known),
            rules::Disposition::Inspect(token) => rules::Decision::Inspect(token, known),
            rules::Disposition::Tagged(tag) => rules::Decision::Tagged(known, tag),
        }
    }

    pub(in crate::field::metadata) fn inspect<A: rules::Push>(
        &mut self,
        (token, known): (P::Inspect, head::Name),
        name: record::Span<'_>,
        value: block::Valued<'_>,
        indexing: crate::field::Indexing,
        retained: &pool::Span,
        scratch: &[u8],
    ) {
        if self
            .core
            .check::<A>(known, value, retained.as_slice(), scratch)
            == rules::Retention::Retain
        {
            let field = record::View::new(name, value.span()).with_index(indexing);
            let status = P::inspect(
                token,
                rules::Observation::new(&mut self.policy, field, retained, value.token),
            );
            self.core.value(status);
        }
    }

    pub(in crate::field::metadata) fn retain<A: rules::Push>(
        &mut self,
        known: head::Name,
        field: block::Valued<'_>,
        retained: &[u8],
        scratch: &[u8],
    ) -> rules::Retention {
        self.core.check::<A>(known, field, retained, scratch)
    }

    pub(in crate::field::metadata) fn path(
        &mut self,
        value: record::Span<'_>,
        start: usize,
    ) -> rules::Retention {
        if self.core.control.validation() != block::Validation::Valid {
            return rules::Retention::Discard;
        }
        let span = start..start + value.len();
        let bytes = value
            .as_slice()
            .filter(|_bytes| Target::check_start(start).is_ok());
        if let Some(bytes @ [b'/', ..]) = bytes {
            let scan = path::Scan::new(bytes);
            let Ok(rest) = scan.front::<false>(scan::after::<{ scan::PATH }>(bytes)) else {
                self.core.control.reject();
                return rules::Retention::Discard;
            };
            let end = bytes.len() - rest.len();
            if let [b'?', raw @ ..] = rest {
                let mut query = Uri::entries(raw, start + end + 1);
                let keep = self
                    .policy
                    .path(Some(&bytes[..end]), span, end, Some(&mut query));
                if query.finish().is_err() {
                    self.core.control.reject();
                    return rules::Retention::Discard;
                }
                return keep;
            }
            return self.policy.path(Some(bytes), span, end, None);
        }
        let Some(end) = self.core.control.accept_path(value) else {
            return rules::Retention::Discard;
        };
        self.policy
            .path(bytes.map(|bytes| &bytes[..end]), span, end, None)
    }

    pub(in crate::field::metadata) fn store(
        &mut self,
        known: head::Name,
        store: rules::Store,
        range: ops::Range<usize>,
        retained: &pool::Span,
    ) {
        match store {
            rules::Store::Scratch => {
                if known == head::Name::Authority && self.core.control.is_request() {
                    self.core.record::<true>(range);
                }
            }
            rules::Store::Tagged(tag) => {
                if known == head::Name::Authority && self.core.control.is_request() {
                    self.core.record::<false>(range.clone());
                }
                let status = P::commit(rules::Commit::new(&mut self.policy, tag, range, retained));
                self.core.value(status);
            }
        }
    }
}

const _: () = {
    assert!(
        core::mem::size_of::<Core<block::Plan>>()
            == size_of::<block::Gate<block::Plan>>() + size_of::<Authority>()
    );
    assert!(
        core::mem::size_of::<Core<block::Response>>() == size_of::<block::Gate<block::Response>>()
    );
};
