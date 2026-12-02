//! Application processing within one collected response's decode deadline.

use dope::core::driver::schedule::clock::Check;
use std::num::NonZero;

use crate::{Request, reply};
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::executor::task::{Fiber, time::budget};
use sark_http::method::Method;

/// Exact application failure or cooperative deadline expiration.
#[derive(Debug)]
pub enum Error<E> {
    Work(E),
    Elapsed(budget::Elapsed),
}

impl<E> Error<E> {
    /// Maps the application failure while retaining the exact expiration.
    pub fn map_work<T>(self, map: impl FnOnce(E) -> T) -> Error<T> {
        match self {
            Self::Work(error) => Error::Work(map(error)),
            Self::Elapsed(elapsed) => Error::Elapsed(elapsed),
        }
    }
}

impl<E> From<budget::Elapsed> for Error<E> {
    fn from(elapsed: budget::Elapsed) -> Self {
        Self::Elapsed(elapsed)
    }
}

/// Processes the collected response under the same deadline as content decoding.
pub trait Process<'app, 'd: 'app, ID: Identity = KeyTag<0>>: Request<'app, 'd, ID> {
    /// The callback receives the collected response's 1-based dispatch attempt.
    /// Redirects begin a new attempt sequence.
    /// Application failures remain inner errors; successful work is checked before return.
    fn process<'r, T, E, F>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
        process: F,
    ) -> impl Fiber<'d, Output = Result<Result<T, E>, Self::Error>> + 'r
    where
        F: FnOnce(
                reply::Scoped<'app, 'd>,
                Check<'d, budget::Elapsed>,
                NonZero<u8>,
            ) -> Result<T, Error<E>>
            + 'r,
        T: 'r,
        E: 'r,
    {
        self.process_observed(method, path, headers, body, |_| {}, process)
    }

    /// Borrows each failed attempt once after retry admission, before backoff.
    /// The failure carries its exact cause, safety, and 1-based attempt within its redirect hop.
    /// Terminal failures remain in the result. Observation cannot change retry admission.
    fn process_observed<'r, T, E, F, O>(
        &'r self,
        method: Method,
        path: &'r str,
        headers: &'r [(&'r str, &'r str)],
        body: &'r [u8],
        observe: O,
        process: F,
    ) -> impl Fiber<'d, Output = Result<Result<T, E>, Self::Error>> + 'r
    where
        O: FnMut(&Self::Error) + 'r,
        F: FnOnce(
                reply::Scoped<'app, 'd>,
                Check<'d, budget::Elapsed>,
                NonZero<u8>,
            ) -> Result<T, Error<E>>
            + 'r,
        T: 'r,
        E: 'r;
}
