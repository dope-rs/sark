use core::{
    cell::Cell,
    mem::{align_of, needs_drop, size_of},
    ops,
};

use dope_runtime::civil::{self, Source as _};
use o3::base::time;
use std::time::{Duration, Instant};

use crate::http::{
    field::{
        Entry, Sink, Source,
        metadata::{map::record, section::ListSize},
    },
    numbers,
    payload::{compress::dynamic::ENTRY_OVERHEAD, response::headers::Group},
};

mod sealed;

pub(super) use sealed::Sealed;

#[doc(hidden)]
pub trait Value: Copy + Sealed {
    const PRESENT: bool;
    type Bytes<'a>: Copy;

    fn project(stamp: &Stamp) -> Self::Bytes<'_>;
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

    fn project(_: &Stamp) -> Self {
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

const DAYS: [[u8; 3]; 7] = [
    *b"Thu", *b"Fri", *b"Sat", *b"Sun", *b"Mon", *b"Tue", *b"Wed",
];
const MONTHS: [[u8; 3]; 12] = [
    *b"Mar", *b"Apr", *b"May", *b"Jun", *b"Jul", *b"Aug", *b"Sep", *b"Oct", *b"Nov", *b"Dec",
    *b"Jan", *b"Feb",
];

impl Stamp {
    pub const LEN: usize = 29;

    /// Formats a Unix timestamp when its civil year fits IMF-fixdate.
    pub const fn from_unix(unix: time::Unix<time::Seconds>) -> Option<Self> {
        let seconds = unix.ticks();
        let day = seconds / 86_400;
        let shifted = (day + 719_468) * 4 + 3;
        let century = shifted / 146_097;
        let within = (shifted % 146_097) as u32 | 3;
        let ordinal = (within % 1_461) / 4;
        let march = 5 * ordinal + 2;
        let month = march / 153;
        let date = (march % 153) / 5 + 1;
        let year = century * 100 + (within / 1_461 + (month >= 10) as u32) as u64;
        if year >= 10_000 {
            return None;
        }
        let daytime = (seconds % 86_400) as usize;
        let [w1, w2, w3] = DAYS[(day % 7) as usize];
        let [d1, d2] = numbers::PAIRS[date as usize];
        let [m1, m2, m3] = MONTHS[month as usize];
        let [y1, y2] = numbers::PAIRS[(year / 100) as usize];
        let [y3, y4] = numbers::PAIRS[(year % 100) as usize];
        let [h1, h2] = numbers::PAIRS[daytime / 3_600];
        let [n1, n2] = numbers::PAIRS[daytime % 3_600 / 60];
        let [s1, s2] = numbers::PAIRS[daytime % 60];
        Some(Stamp([
            w1, w2, w3, b',', b' ', d1, d2, b' ', m1, m2, m3, b' ', y1, y2, y3, y4, b' ', h1, h2,
            b':', n1, n2, b':', s1, s2, b' ', b'G', b'M', b'T',
        ]))
    }
}

impl Value for Stamp {
    const PRESENT: bool = true;
    type Bytes<'a> = &'a [u8; Self::LEN];

    fn project(stamp: &Stamp) -> Self::Bytes<'_> {
        stamp
    }

    fn at(clock: &Sampled, now: Instant) -> Option<Self> {
        clock.0.sample::<false>(now)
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
pub struct Clock(Cache<Stamp>);

impl Clock {
    pub fn new() -> Result<Self, Error> {
        let now = Instant::now();
        Ok(Self(Cache {
            stamp: Cell::new(Self::read()?),
            tick: Cell::new(expiry(now)),
        }))
    }

    pub fn stamp(&self, now: Instant) -> Stamp {
        self.0.sample::<true>(now)
    }

    fn read() -> Result<Stamp, Error> {
        let now = civil::System::NEW.read()?;
        Stamp::from_unix(now.floor_secs()).ok_or(Error::Range)
    }
}

fn expiry(now: Instant) -> Option<Instant> {
    now.checked_add(Duration::from_secs(1))
}

#[derive(Default)]
struct Cache<S> {
    stamp: Cell<S>,
    tick: Cell<Option<Instant>>,
}

impl<S: Copy + From<Stamp> + Into<Option<Stamp>>> Cache<S> {
    fn sample<const KEEP: bool>(&self, now: Instant) -> S {
        let due = match self.tick.get() {
            Some(next) => now >= next,
            None => self.stamp.get().into().is_none(),
        };
        if due {
            self.refresh::<KEEP>(now);
        }
        self.stamp.get()
    }

    #[cold]
    fn refresh<const KEEP: bool>(&self, now: Instant) {
        if let Ok(stamp) = Clock::read() {
            self.stamp.set(stamp.into());
        } else if !KEEP {
            return;
        }
        self.tick.set(expiry(now));
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct Sampled(Cache<Option<Stamp>>);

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

    fn bytes(&self) -> Option<&[u8; Stamp::LEN]> {
        V::bytes(self.stamp.as_ref()?.value())
    }
}

impl<F: Source, V: Value> Source for Dated<F, V> {
    const RESPONSE: Option<(Entry<'static>, &'static Group<'static>)> = F::RESPONSE;
    const SECTION_SIZE: Option<usize> = match F::SECTION_SIZE {
        Some(fields) => fields.checked_add(Self::SIZE),
        None => None,
    };
    const EXACT_SECTION: Option<ListSize<Self, ()>> = match F::EXACT_SECTION {
        Some(fields) => ListSize::measured(fields.size().checked_add(Self::SIZE)),
        None => None,
    };

    fn dates(&self) -> impl Iterator<Item = &[u8; Stamp::LEN]> {
        self.fields.dates().chain(self.bytes())
    }

    fn emit<'field, Out: Sink<'field>>(&'field self, sink: Out) -> Result<Out, Out::Error> {
        let sink = self.fields.emit(sink)?;
        match self.bytes() {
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
