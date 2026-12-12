use std::{num, ops::Deref};

use o3::{
    alloc,
    base::num::bounded,
    buffer::{
        self,
        pool::{self, owners, state},
    },
};

#[doc(hidden)]
pub mod dynamic;
mod ffi;
pub mod inflate;

type Backing = owners::Plain<pool::Fixed<{ Gzip::SLOTS.get() }, { Gzip::CAPACITY.get() }>>;

/// Compression storage selected when constructing a protocol connection.
pub trait Compression: Sized {
    /// Optional encoding always retains inputs shorter than this.
    const OPTIONAL_MIN: usize = 0;

    fn try_new() -> Result<Self, alloc::Error>;

    /// Returns a smaller gzip body or keeps the original bytes unchanged.
    fn encode(&mut self, bytes: &[u8]) -> Option<Frozen>;

    fn try_encode(&mut self, bytes: &[u8]) -> Result<Frozen, Error>;
}

/// A completed gzip member retaining its original output slot.
pub struct Frozen(pool::Span<Backing, pool::Owned, pool::Frozen>);

impl Frozen {
    pub const fn wire_len(&self) -> Capacity {
        ffi::wire_len(self)
    }
}

impl Deref for Frozen {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl buffer::Residency for Frozen {
    fn resident(&self) -> usize {
        self.0.resident()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Unavailable,
    Input { actual: usize, limit: usize },
    Exhausted,
    Output { capacity: usize },
}

pub struct Gzip {
    pool: pool::Pool<state::Uninit, Backing>,
    codec: ffi::Codec,
}

impl Gzip {
    pub const SLOTS: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(31);
    pub const CAPACITY: num::NonZero<usize> =
        num::NonZero::<usize>::MIN.saturating_add(256 * 1024 - 1);
}

/// Level 1 closes nonfinal blocks at 65,535 bytes or 8,192 matches of at least four bytes.
/// At most eight blocks and three extra stored chunks fit with framing in one slot.
const MAX_INPUT: usize = 262_035;
type Capacity = bounded::raw::U32<{ (ffi::FRAMING + 1) as u32 }, { Gzip::CAPACITY.get() as u32 }>;

impl Compression for Gzip {
    /// libdeflate 1.27 at level 1 emits stored blocks through 51 bytes.
    const OPTIONAL_MIN: usize = 52;

    fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            pool: pool::Pool::try_from(pool::Fixed::new())?,
            codec: ffi::Codec::try_new()?,
        })
    }

    fn encode(&mut self, src: &[u8]) -> Option<Frozen> {
        let limit = bounded::raw::U32::<
            { (Self::OPTIONAL_MIN - 1) as u32 },
            { (MAX_INPUT - 1) as u32 },
        >::from_usize(src.len().wrapping_sub(1))?;
        let slot = self.pool.acquire()?;
        ffi::write(&mut self.codec, src, limit.widen(), slot)
    }

    fn try_encode(&mut self, src: &[u8]) -> Result<Frozen, Error> {
        if src.len() > MAX_INPUT {
            return Err(Error::Input {
                actual: src.len(),
                limit: MAX_INPUT,
            });
        }
        let slot = self.pool.acquire().ok_or(Error::Exhausted)?;
        let limit = Capacity::exact::<{ Self::CAPACITY.get() as u32 }>();
        ffi::write(&mut self.codec, src, limit, slot).ok_or(Error::Output {
            capacity: limit.into_usize(),
        })
    }
}

impl Compression for () {
    fn try_new() -> Result<Self, alloc::Error> {
        Ok(())
    }

    fn encode(&mut self, _: &[u8]) -> Option<Frozen> {
        None
    }

    fn try_encode(&mut self, _: &[u8]) -> Result<Frozen, Error> {
        Err(Error::Unavailable)
    }
}
