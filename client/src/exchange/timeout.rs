use dope::core::executor::task::time::budget;

/// Exact call phase and budget bound that expired.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(C)]
#[derive(Debug)]
pub struct Error {
    phase: Phase,
    elapsed: budget::Elapsed,
}

/// Exact call phase whose deadline expired.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Phase {
    Dispatch,
    Head,
    Body,
    Decode,
    Backoff,
}

impl Error {
    pub const fn phase(self) -> Phase {
        self.phase
    }

    pub const fn elapsed(self) -> budget::Elapsed {
        self.elapsed
    }
}

impl Phase {
    pub const fn expire(self, elapsed: budget::Elapsed) -> Error {
        Error {
            phase: self,
            elapsed,
        }
    }

    pub(crate) const fn failure<E, M>(self, elapsed: budget::Elapsed) -> crate::Failure<E, M> {
        let safety = match self {
            Self::Dispatch | Self::Backoff => crate::Safety::BeforeSubmit,
            Self::Head | Self::Body | Self::Decode => crate::Safety::PossiblyCommitted,
        };
        crate::Failure::new(crate::Error::Timeout(self.expire(elapsed)), safety)
    }
}

const _: () = {
    assert!(size_of::<Phase>() == 1);
    assert!(size_of::<Error>() == 2);
    assert!(size_of::<Error>() <= size_of::<budget::Error>());
    assert!(align_of::<Error>() <= align_of::<budget::Error>());
};
