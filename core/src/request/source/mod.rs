use o3::buffer::{
    self,
    pool::{self, owners, packed::Records},
    storage::Shared,
};

use crate::http::field::metadata::{packed, section::storage::Bytes};

pub(super) mod bound;
mod seal;

pub(super) use seal::Seal;

/// Closed set of immutable byte owners accepted by a validated request.
pub trait Source: AsRef<[u8]> + Seal {
    type Storage: buffer::raw::Source;
}

impl Source for &[u8] {
    type Storage = Self;
}

impl<const N: usize> Source for &[u8; N] {
    type Storage = Self;
}

impl Source for Shared {
    type Storage = Self;
}

impl Source for Bytes {
    type Storage = pool::Span<owners::Plain, pool::Owned, pool::Frozen>;
}

impl<const PREFIX: usize> Source for packed::Decoded<pool::Span, PREFIX> {
    type Storage = Records<pool::Span, PREFIX>;
}

impl<S: Source, const PREFIX: usize> Source for packed::Decoded<S, PREFIX> {
    type Storage = Records<S::Storage, PREFIX>;
}
