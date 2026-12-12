use core::{
    cell::Cell,
    mem::{align_of, needs_drop, size_of},
    ops,
};

use dope_runtime::civil::{self, Source as _};
use o3::base::time;
use std::time::{Duration, Instant};

use crate::{
    field::{
        Entry, Sink, Source,
        metadata::{map::record, section::ListSize},
    },
    payload::compress::dynamic::ENTRY_OVERHEAD,
};

mod sealed;

pub(crate) use sealed::Sealed;

#[doc(hidden)]
pub trait Value: Copy + Sealed {
    const PRESENT: bool;
    type Bytes<'a>: Copy;

    fn load(clock: &Clock) -> Self;
    fn at(clock: &Sampled, now: Instant) -> Option<Self>;
    fn value(&self) -> Self::Bytes<'_>;
    fn bytes(value: Self::Bytes<'_>) -> Option<&[u8; Stamp::LEN]>;
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct Omit;

impl Value for Omit {
    const PRESENT: bool = false;
    type Bytes<'a> = Self;

    fn load(_: &Clock) -> Self {
        Self
    }

    fn at(_: &Sampled, _: Instant) -> Option<Self> {
        Some(Self)
    }

    fn value(&self) -> Self::Bytes<'_> {
        *self
    }

    fn bytes(_: Self::Bytes<'_>) -> Option<&[u8; Stamp::LEN]> {
        None
    }
}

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
}

impl Value for Stamp {
    const PRESENT: bool = true;
    type Bytes<'a> = &'a [u8; Self::LEN];

    fn load(clock: &Clock) -> Self {
        clock.stamp.get()
    }

    fn at(clock: &Sampled, now: Instant) -> Option<Self> {
        let held = clock.0.get();
        if let Some((stamp, read)) = held
            && now.saturating_duration_since(read) < Duration::from_secs(1)
        {
            return Some(stamp);
        }
        match Clock::read() {
            Ok(stamp) => {
                clock.0.set(Some((stamp, now)));
                Some(stamp)
            }
            Err(_) => held.map(|held| held.0),
        }
    }

    fn value(&self) -> Self::Bytes<'_> {
        self
    }

    fn bytes(value: Self::Bytes<'_>) -> Option<&[u8; Self::LEN]> {
        Some(value)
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

#[doc(hidden)]
#[derive(Default)]
pub struct Sampled(Cell<Option<(Stamp, Instant)>>);

#[doc(hidden)]
pub struct Dated<F, V> {
    fields: F,
    stamp: Option<V>,
}

impl<F, V> Dated<F, V> {
    pub const fn new(fields: F, stamp: Option<V>) -> Self {
        Self { fields, stamp }
    }
}

impl<F: Source, V: Value> Dated<F, V> {
    const SIZE: usize = if V::PRESENT {
        b"date".len() + Stamp::LEN + ENTRY_OVERHEAD
    } else {
        0
    };
}

impl<F: Source, V: Value> Source for Dated<F, V> {
    const SECTION_SIZE: Option<usize> = match F::SECTION_SIZE {
        Some(fields) => fields.checked_add(Self::SIZE),
        None => None,
    };
    const EXACT_SECTION: Option<ListSize<Self, ()>> = match F::EXACT_SECTION {
        Some(fields) => ListSize::measured(fields.size().checked_add(Self::SIZE)),
        None => None,
    };

    fn emit<'field, Out: Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        let sink = self.fields.emit(sink)?;
        match self
            .stamp
            .as_ref()
            .and_then(|stamp| V::bytes(stamp.value()))
        {
            Some(stamp) => sink.entry(Entry::from_record(record::Entry::new(b"date", stamp))),
            None => Ok(sink),
        }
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
