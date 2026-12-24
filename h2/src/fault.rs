use crate::hpack;
use std::num;

/// what a peer did wrong, on one stream or to the whole connection
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Fault {
    pub(crate) code: crate::Code,
    pub(crate) stream: Option<num::NonZeroU32>,
}

impl From<hpack::Fault> for Fault {
    fn from(fault: hpack::Fault) -> Self {
        Self::end(match fault {
            hpack::Fault::Broken => crate::Code::Compression,
            hpack::Fault::Calm => crate::Code::Calm,
        })
    }
}

impl From<sark::Spent> for Fault {
    fn from(sark::Spent: sark::Spent) -> Self {
        Self::end(crate::Code::Calm)
    }
}

impl Fault {
    pub(crate) const BAD: Self = Self::end(crate::Code::Protocol);
    pub(crate) const SIZE: Self = Self::end(crate::Code::Size);
    /// not its fault but ours
    pub(crate) const LOST: Self = Self::end(crate::Code::Internal);

    pub(crate) const fn end(code: crate::Code) -> Self {
        Self { code, stream: None }
    }

    pub(crate) const fn on(stream: num::NonZeroU32, code: crate::Code) -> Self {
        Self {
            code,
            stream: Some(stream),
        }
    }
}
