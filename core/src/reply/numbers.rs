use crate::reply;
use std::num;

/// a list of whole numbers; asked of the list, as another crate may call its own `Box` a number, but no list of it
pub trait Numbers {
    /// what it goes out as: JSON, or the bytes that it is
    const MEDIA: &'static reply::Media = &reply::JSON;

    fn bytes(&self) -> Option<&[u8]> {
        None
    }

    /// the same for a list that is given away
    fn own(list: Self::Owned) -> Result<Vec<u8>, Self::Owned>
    where
        Self: ToOwned,
    {
        Err(list)
    }
}

impl Numbers for [u8] {
    const MEDIA: &'static reply::Media = &reply::BYTES;

    fn bytes(&self) -> Option<&[u8]> {
        Some(self)
    }

    fn own(list: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
        Ok(list)
    }
}

impl Numbers for [u16] {}
impl Numbers for [u32] {}
impl Numbers for [u64] {}
impl Numbers for [u128] {}
impl Numbers for [usize] {}
impl Numbers for [i8] {}
impl Numbers for [i16] {}
impl Numbers for [i32] {}
impl Numbers for [i64] {}
impl Numbers for [i128] {}
impl Numbers for [isize] {}

impl Numbers for [num::NonZeroU8] {}
impl Numbers for [num::NonZeroU16] {}
impl Numbers for [num::NonZeroU32] {}
impl Numbers for [num::NonZeroU64] {}
impl Numbers for [num::NonZeroU128] {}
impl Numbers for [num::NonZeroUsize] {}
impl Numbers for [num::NonZeroI8] {}
impl Numbers for [num::NonZeroI16] {}
impl Numbers for [num::NonZeroI32] {}
impl Numbers for [num::NonZeroI64] {}
impl Numbers for [num::NonZeroI128] {}
impl Numbers for [num::NonZeroIsize] {}
