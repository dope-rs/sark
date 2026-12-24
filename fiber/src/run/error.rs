use dope_manifold::conn;
use std::{error, fmt};

/// why a server did not start: what it was about, and why
///
/// ```compile_fail,E0277
/// struct Cause;
/// let _ = sark_fiber::run::Error::new("cannot start", Cause);
/// ```
pub struct Error(String);

impl Error {
    pub fn new(what: impl fmt::Display, why: impl fmt::Display) -> Self {
        Self(format!("{what}: {why}"))
    }

    pub(super) fn door(door: impl fmt::Display, why: impl fmt::Display) -> Self {
        Self::new(format_args!("cannot listen on {door}"), why)
    }

    pub(super) fn marker(why: dope_runtime::Blocked) -> Self {
        Self(why.to_string())
    }

    pub(super) fn tls(why: impl fmt::Display) -> Self {
        Self::new("cannot listen for TLS", why)
    }

    pub(super) fn worker(why: impl fmt::Display) -> Self {
        Self::new("cannot start a worker", why)
    }

    pub(super) fn rows(why: conn::Miss) -> Self {
        Self::new("cannot place the connections", why)
    }

    pub(super) fn resource(why: impl fmt::Display) -> Self {
        Self::new("a resource was refused", why)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// `main` shows this one
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl error::Error for Error {}
