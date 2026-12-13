use o3::{alloc, buffer::storage::text::cut};

use crate::http::uri::target::{self, Error, Target};

/// An admitted owned target whose canonical bytes are materialized on consumption.
/// Admission keeps the original buffer and checks every grammar and offset bound.
pub struct Plan(cut::Plan<3, b'/', Self>);

impl cut::Lead for Plan {
    const TEXT: &'static str = "http://";
}

impl Plan {
    pub(super) fn layout(value: &str) -> Result<([usize; 4], cut::Edit), Error> {
        let (scheme, raw, tail) = target::split(value)?;
        let scheme = scheme.len();
        let host = scheme + 3 + target::host(raw)?;
        let end = value.len() - tail.len();
        let (edit, len) = match target::path_len(target::origin_start(tail)?)? {
            0 => (cut::Edit::Insert, 1),
            length => (cut::Edit::Keep, length as usize),
        };
        let path = end.checked_add(len).ok_or(Error::Length)?;
        Ok(([scheme, host, end, path], edit))
    }

    pub fn parse(value: String) -> Result<Self, Error> {
        let (cuts, edit) = Self::layout(&value)?;
        Ok(Self(cut::Plan::try_new(value, cuts, edit)?))
    }

    /// Admits an HTTP authority with the root origin form.
    pub fn http(value: String) -> Result<Self, Error> {
        let host = 7 + target::host(&value)?;
        let end = 7 + value.len();
        Ok(Self(cut::Plan::try_new(
            value,
            [4, host, end, end + 1],
            cut::Edit::Wrap,
        )?))
    }

    pub fn is_root(&self) -> bool {
        self.0.span() == 1
    }

    /// Reuses an exact allocation and otherwise allocates the canonical bytes once.
    pub fn try_build(self) -> Result<Target, alloc::Exhausted> {
        self.0.try_build().map(Target)
    }
}
