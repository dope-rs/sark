use o3::buffer::storage::text::cut;

use crate::http::uri::target::{self, Error, Origin, Target};

/// An admitted relative or origin-form path and optional query.
#[derive(Clone, Copy)]
pub struct Relative<'a>(cut::Point<'a>);

impl<'a> Relative<'a> {
    pub fn from_target(target: &'a Target) -> Self {
        Self(target.0.tail())
    }

    pub const fn as_str(&self) -> &'a str {
        self.0.as_str()
    }

    pub fn parse(value: &'a str) -> Result<Self, Error> {
        Ok(Self(target::path_end(value)?))
    }

    /// Resolves only admitted components; normalization cannot introduce new bytes
    /// other than path separators, so the original grammar proof remains valid.
    /// Materialization precedes offset narrowing.
    pub fn resolve(self, base: &Target) -> Result<Target, Error> {
        if self.as_str().is_empty() {
            return base.try_clone().map_err(Error::Allocation);
        }
        if self.as_str().starts_with('/') && !self.has_dots() {
            return base.with_origin(Origin(self.0));
        }
        self.normalized(base)
    }

    pub(super) fn normalized(self, base: &Target) -> Result<Target, Error> {
        let (path, query) = self.0.split();
        if path.is_empty() {
            return Ok(Target(base.0.try_suffix(query)?));
        }
        let (prefix, path) = match path.strip_prefix('/') {
            Some(path) => ("", path),
            None => (base.0.body(), path),
        };
        let segments = segments(prefix, path);
        let len = segments.clone().try_fold(0usize, |len, part| {
            len.checked_add(part.len() + 1).ok_or(Error::Length)
        })?;
        let mut fill = cut::Fill::try_new(&base.0, len, query)?;
        for part in segments {
            fill.try_push(part)?;
        }
        Ok(Target(fill.try_finish()?))
    }

    pub(super) fn has_dots(self) -> bool {
        self.0
            .split()
            .0
            .split('/')
            .any(|part| matches!(part, "." | ".."))
    }
}

/// Yields normalized segments from the end without storing or joining them.
/// `prefix` excludes the root slash of the base path.
fn segments<'a>(prefix: &'a str, path: &'a str) -> impl Iterator<Item = &'a str> + Clone {
    let mut dirs = prefix.rsplit('/');
    let _ = dirs.next();
    let mut parts = path.rsplit('/');
    let (leaf, mut parents) = match parts.next() {
        Some(".") => (Some(""), 0usize),
        Some("..") => (Some(""), 1),
        leaf => (leaf, 0),
    };
    let rest = parts.chain(dirs).filter(move |part| match *part {
        "." => false,
        ".." => {
            parents += 1;
            false
        }
        _ if parents != 0 => {
            parents -= 1;
            false
        }
        _ => true,
    });
    leaf.into_iter().chain(rest)
}
