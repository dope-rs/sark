use core::{
    cell::Cell,
    mem::{align_of, needs_drop, size_of},
    ops,
};

use dope_runtime::civil::{self, Source};
use o3::base::time;

mod sealed;

/// An IMF-fixdate field value with its wire length encoded in the type.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Stamp([u8; 29]);

impl Stamp {
    pub const LEN: usize = 29;

    /// Formats a Unix timestamp when its civil year fits IMF-fixdate.
    pub const fn from_unix(unix: time::Unix<time::Seconds>) -> Option<Self> {
        let seconds = unix.ticks();
        sealed::stamp(seconds / 86_400, seconds)
    }

    pub const fn as_bytes(&self) -> &[u8; Self::LEN] {
        &self.0
    }
}

impl ops::Deref for Stamp {
    type Target = [u8; Self::LEN];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Driver-local civil clock for automatic HTTP/1 Date fields.
pub struct Clock {
    stamp: Cell<Stamp>,
}

impl Clock {
    pub fn new() -> Result<Self, Error> {
        Ok(Self {
            stamp: Cell::new(Self::read()?),
        })
    }

    pub fn load(&self) -> Stamp {
        self.stamp.get()
    }

    /// Advances the cached stamp when civil time is representable. A failed
    /// sample leaves the last valid HTTP date intact.
    pub fn refresh(&self) {
        if let Ok(stamp) = Self::read() {
            self.stamp.set(stamp);
        }
    }

    fn read() -> Result<Stamp, Error> {
        let now = civil::System::NEW.read()?;
        Stamp::from_unix(now.floor_secs()).ok_or(Error::Range)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Civil(civil::Error),
    Range,
}

impl From<civil::Error> for Error {
    fn from(error: civil::Error) -> Self {
        Self::Civil(error)
    }
}

const _: () = {
    assert!(size_of::<Stamp>() == Stamp::LEN);
    assert!(align_of::<Stamp>() == 1);
    assert!(!needs_drop::<Stamp>());
};
