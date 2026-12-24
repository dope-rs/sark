use crate::reply;

/// how long a body is: guessed until it stands, known before, open to its end, or not said at all
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Size {
    Later(u64),
    Known(u64),
    Open,
    None,
}

impl Size {
    /// so long as far as anybody knows, though its head may not say it
    #[inline(always)]
    pub(in crate::reply) fn near<M>(self, body: &impl reply::Body<M>) -> u64 {
        match self {
            Self::Later(size) | Self::Known(size) => size,
            Self::Open | Self::None => body.size().unwrap_or_else(|| body.guess()) as u64,
        }
    }

    /// so long as far as anybody knows before it is written, 0 if nothing is said
    pub const fn guess(self) -> u64 {
        match self {
            Self::Later(size) | Self::Known(size) => size,
            Self::Open | Self::None => 0,
        }
    }
}
