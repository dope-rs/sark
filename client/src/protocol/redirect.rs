use std::{collections::TryReserveError, mem, str};

use sark_core::http::{
    method::Method,
    payload::response::status,
    uri::{self, target},
};

#[derive(Debug)]
pub enum Error {
    Uri(target::Error),
    Parts(target::Error),
    MissingScheme,
    Location,
    LocationUtf8(str::Utf8Error),
    Allocation(TryReserveError),
    Limit,
    Loop,
}

use crate::{Failure, Safety, protocol::response};

fn possibly_committed<E, M>(cause: crate::Error<E, M>) -> Failure<E, M> {
    Failure::new(cause, Safety::PossiblyCommitted)
}

fn is_same(a: &target::Target, b: &target::Target) -> bool {
    a.scheme_str()
        .zip(b.scheme_str())
        .is_some_and(|(left, right)| {
            let scheme = if left.eq_ignore_ascii_case("http") {
                uri::Scheme::Http
            } else if left.eq_ignore_ascii_case("https") {
                uri::Scheme::Https
            } else {
                uri::Scheme::Other
            };
            left.eq_ignore_ascii_case(right) && a.parts().is_same(b.parts(), scheme)
        })
}

fn without_fragment(location: &str) -> &str {
    location.split_once('#').map_or(location, |split| split.0)
}

fn resolve(base: &target::Target, location: &str) -> Result<(target::Target, bool), crate::Error> {
    let target = if let Some(scheme) = location
        .split_inclusive([':', '/', '?'])
        .next()
        .and_then(|part| part.strip_suffix(':'))
    {
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            uri::Scheme::parse(scheme.as_bytes())
                .map_err(target::Error::Scheme)
                .map_err(Error::Uri)
                .map_err(crate::Error::Redirect)?;
            return Err(crate::Error::Origin(crate::OriginError::UnsupportedScheme));
        }
        target::Target::parse(location)
    } else if location.starts_with("//") {
        let scheme = base
            .scheme_str()
            .ok_or(crate::Error::Redirect(Error::MissingScheme))?;
        let capacity = scheme
            .len()
            .checked_add(1)
            .and_then(|len| len.checked_add(location.len()))
            .ok_or(crate::Error::Redirect(Error::Uri(target::Error::Length)))?;
        let mut absolute = String::new();
        absolute
            .try_reserve_exact(capacity)
            .map_err(Error::Allocation)
            .map_err(crate::Error::Redirect)?;
        absolute.push_str(scheme);
        absolute.push(':');
        absolute.push_str(location);
        target::Plan::parse(absolute)
            .and_then(|plan| plan.try_build().map_err(target::Error::Allocation))
    } else {
        let target = if location.is_empty() {
            base.try_clone().map_err(target::Error::Allocation)
        } else {
            target::Relative::parse(location)
                .map_err(|error| crate::Error::Redirect(Error::Uri(error)))?
                .resolve(base)
        }
        .map_err(|error| crate::Error::Redirect(Error::Parts(error)))?;
        return Ok((target, base.scheme_str().is_some()));
    }
    .map_err(Error::Uri)
    .map_err(crate::Error::Redirect)?
    .normalize()
    .map_err(|error| crate::Error::Redirect(Error::Parts(error)))?;
    let local = is_same(base, &target);
    Ok((target, local))
}

fn follow(current: &target::Target, location: &str) -> Result<target::Target, crate::Error> {
    match resolve(current, location)? {
        (next, true) => Ok(next),
        (_, false) => Err(crate::Error::Request(crate::RequestError::CrossOrigin)),
    }
}

enum Current<'a> {
    Borrowed(target::Relative<'a>),
    Owned { visited: History, local: bool },
}

struct History {
    current: target::Target,
    prior: Vec<target::Target>,
}

impl History {
    fn contains(&self, target: &target::Target, prior: u32) -> bool {
        let path = target.path_query();
        self.current.path_query() == path
            || self
                .prior
                .iter()
                .rev()
                .take(prior as usize)
                .any(|prior| prior.path_query() == path)
    }

    fn try_push(&mut self, target: target::Target) -> Result<(), crate::Error> {
        self.prior
            .try_reserve(1)
            .map_err(Error::Allocation)
            .map_err(crate::Error::Redirect)?;
        self.prior.push(mem::replace(&mut self.current, target));
        Ok(())
    }
}

/// A borrowed request transaction whose redirect policy is independent of
/// the connector used to dispatch it.
pub struct Machine<'a> {
    target: State<'a>,
    method: Method,
    body: Option<&'a [u8]>,
}

impl<'a> Machine<'a> {
    pub fn new(
        limit: u32,
        base: &'a target::Target,
        path: &'a str,
        method: Method,
        body: &'a [u8],
    ) -> Result<Self, crate::Error> {
        Ok(Self {
            target: State::new(limit, base, path)?,
            method,
            body: Some(body),
        })
    }

    pub fn method(&self) -> &Method {
        &self.method
    }

    pub fn body(&self) -> Option<&'a [u8]> {
        self.body
    }

    pub fn origin(&self) -> &target::Target {
        self.target.origin()
    }

    pub fn is_base(&self) -> bool {
        self.target.is_base()
    }

    #[doc(hidden)]
    pub fn safety(&self) -> Safety {
        if self.target.has_prior() {
            Safety::PossiblyCommitted
        } else {
            Safety::BeforeSubmit
        }
    }

    /// Statuses outside 301, 302, 303, 307, and 308 are final responses.
    /// Looks up the location only when that status requires a redirect.
    /// Redirects to another origin fail before any request is replayed.
    pub fn response(
        mut self,
        status: status::Code,
        fields: &[u8],
    ) -> Result<Option<Self>, Failure> {
        let get = match status {
            status::Code::MOVED_PERMANENTLY | status::Code::FOUND => self.method == Method::POST,
            status::Code::SEE_OTHER => self.method != Method::HEAD,
            status::Code::TEMPORARY_REDIRECT | status::Code::PERMANENT_REDIRECT => false,
            _ => return Ok(None),
        };
        let location = response::find(fields, b"location")
            .ok_or(crate::Error::Redirect(Error::Location))
            .map_err(possibly_committed)?;
        let location = str::from_utf8(location)
            .map_err(Error::LocationUtf8)
            .map_err(crate::Error::Redirect)
            .map_err(possibly_committed)?;
        self.target
            .advance(location, get && self.method != Method::GET)
            .map_err(possibly_committed)?;
        if get {
            self.method = Method::GET;
            self.body = None;
        }
        Ok(Some(self))
    }
}

impl Target for Machine<'_> {
    fn origin_form(&self) -> &str {
        self.target.origin_form()
    }
}

/// An HTTP request target that exposes its origin-form path without changing
/// ownership.
pub trait Target {
    fn origin_form(&self) -> &str;
}

/// Redirect state that borrows the initial target until a redirect requires
/// owned URI and loop-history storage.
pub struct State<'a> {
    limit: u32,
    /// Redirects preserve the method or change it once to GET. This phase's
    /// initial budget stays >= limit; the difference counts its history suffix.
    phase_limit: u32,
    base: &'a target::Target,
    current: Current<'a>,
}

impl<'a> State<'a> {
    pub fn new(limit: u32, base: &'a target::Target, path: &'a str) -> Result<Self, crate::Error> {
        let path = without_fragment(path);
        let current = match borrowable_target(base, path)? {
            Some(path) => Current::Borrowed(path),
            None => {
                let (target, local) = resolve(base, path)?;
                Current::Owned {
                    local,
                    visited: History {
                        current: target,
                        prior: Vec::new(),
                    },
                }
            }
        };
        Ok(Self {
            limit,
            phase_limit: limit,
            base,
            current,
        })
    }

    pub fn origin(&self) -> &target::Target {
        match &self.current {
            Current::Borrowed(_) => self.base,
            Current::Owned { visited, .. } => visited.prior.first().unwrap_or(&visited.current),
        }
    }

    pub fn is_base(&self) -> bool {
        match &self.current {
            Current::Borrowed(_) => true,
            Current::Owned { local, .. } => *local,
        }
    }

    fn has_prior(&self) -> bool {
        match &self.current {
            Current::Borrowed(_) => false,
            Current::Owned { visited, .. } => !visited.prior.is_empty(),
        }
    }

    fn advance(&mut self, location: &str, changed: bool) -> Result<(), crate::Error> {
        if self.limit == 0 {
            return Err(crate::Error::Redirect(Error::Limit));
        }
        let location = without_fragment(location);
        match &mut self.current {
            Current::Borrowed(path) => {
                let initial = path
                    .resolve(self.base)
                    .map_err(|error| crate::Error::Redirect(Error::Parts(error)))?;
                let next = follow(&initial, location)?;
                if !changed && initial.path_query() == next.path_query() {
                    return Err(crate::Error::Redirect(Error::Loop));
                }
                let mut prior = Vec::new();
                prior
                    .try_reserve_exact(self.limit.min(16) as usize)
                    .map_err(Error::Allocation)
                    .map_err(crate::Error::Redirect)?;
                prior.push(initial);
                self.current = Current::Owned {
                    visited: History {
                        current: next,
                        prior,
                    },
                    local: true,
                };
            }
            Current::Owned { visited, .. } => {
                let next = follow(&visited.current, location)?;
                if !changed && visited.contains(&next, self.phase_limit - self.limit) {
                    return Err(crate::Error::Redirect(Error::Loop));
                }
                visited.try_push(next)?;
            }
        }
        self.limit -= 1;
        if changed {
            self.phase_limit = self.limit;
        }
        Ok(())
    }
}

impl Target for State<'_> {
    fn origin_form(&self) -> &str {
        match &self.current {
            Current::Borrowed(path) => path.as_str(),
            Current::Owned { visited, .. } => visited.current.path_query(),
        }
    }
}

fn borrowable_target<'a>(
    base: &'a target::Target,
    target: &'a str,
) -> Result<Option<target::Relative<'a>>, crate::Error> {
    if target.is_empty() {
        return Ok(Some(target::Relative::from_target(base)));
    }
    let path = target.split_once('?').map_or(target, |split| split.0);
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.split('/').any(|segment| matches!(segment, "." | ".."))
    {
        return Ok(None);
    }
    target::Relative::parse(target)
        .map(Some)
        .map_err(|error| crate::Error::Redirect(Error::Uri(error)))
}
