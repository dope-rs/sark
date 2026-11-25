use o3::buffer::{resident, segments};
use sark_core::{
    body::{self, admit, buffered, credit},
};

use crate::server::payload;

/// H2 request-body accounting state and DATA owners, moved as one capability.
#[repr(transparent)]
pub(crate) struct Buffer<'d, O: credit::Origin = credit::raw::Stored> {
    pub(in crate::server) inner: buffered::State<segments::Chain<resident::Shared<'d>>, O>,
}

/// Exact DATA ownership after one H2 request-buffer transition.
#[must_use = "a rejected DATA owner must be handled"]
pub(crate) enum Push<D> {
    Accepted,
    Rejected { input: D, error: payload::Error },
}

impl From<core::convert::Infallible> for Buffer<'_> {
    fn from(never: core::convert::Infallible) -> Self {
        match never {}
    }
}

impl From<admit::Track<admit::Open>> for Buffer<'_> {
    fn from(open: admit::Track<admit::Open>) -> Self {
        Self {
            inner: buffered::State::new(open),
        }
    }
}

impl From<admit::Track<admit::Finished>> for Buffer<'_> {
    fn from(finished: admit::Track<admit::Finished>) -> Self {
        Self {
            inner: buffered::State::finished(finished),
        }
    }
}

impl<'d, O: credit::Origin> Buffer<'d, O> {
    pub(crate) const fn len(&self) -> usize {
        self.inner.len()
    }

    pub(crate) fn discard<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        evidence: E,
    ) -> Result<(), payload::Error> {
        payload::discard(self.inner.into_release(), ledger, evidence)
    }
}

impl<'d, O: credit::Origin> Buffer<'d, O> {


    pub(crate) fn try_finish<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut evidence: E,
    ) -> Result<
        body::Body<segments::Shape<resident::Shared<'d>>>,
        buffered::Rejected<segments::Chain<resident::Shared<'d>>, segments::Shape<resident::Shared<'d>>, O>,
    > {
        self.inner.try_finish(ledger, &mut evidence)
    }
}

pub(crate) fn classify<D>(pushed: buffered::Push<D, segments::Error>) -> Push<D> {
    match pushed {
        buffered::Push::Accepted | buffered::Push::Discarded(_) => Push::Accepted,
        buffered::Push::Rejected { input, error } => {
            let error = match error {
                buffered::Error::Body(error) => payload::Error::Body(error),
                buffered::Error::Retain(error) => payload::Error::Segments(error),
            };
            Push::Rejected { input, error }
        }
    }
}
