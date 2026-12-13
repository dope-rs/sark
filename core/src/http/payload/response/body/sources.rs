use o3::buffer::{self, hold, resident, segments, storage};
use std::ops::Range;

use crate::{http::payload::fixed, request};

pub trait Sealed {
    const COPY_INLINE: bool = false;
    const SHARED_OWNER: bool = false;
}

pub(super) trait Admit {
    const CAN_INLINE: bool = false;
    const SHARED_OWNER: bool = false;
}

impl<T: buffer::raw::Source> Sealed for T
where
    storage::NonEmpty<T>: Admit,
{
    const SHARED_OWNER: bool = <storage::NonEmpty<T> as Admit>::SHARED_OWNER;
}

impl Admit for storage::NonEmpty<Vec<u8>> {
    const CAN_INLINE: bool = true;
}

impl Admit for storage::NonEmpty<storage::Owned> {}

impl Admit for storage::NonEmpty<storage::Shared> {
    const SHARED_OWNER: bool = true;
}

impl Admit for storage::NonEmpty<storage::Shared<resident::State<'_>>> {
    const SHARED_OWNER: bool = true;
}

impl Admit for storage::NonEmpty<&mut storage::Shared<resident::State<'_>>> {
    const CAN_INLINE: bool = true;
}

impl Sealed for [u8; 0] {}

impl Sealed for &[u8] {}

impl Sealed for &str {}

impl Sealed for storage::NonEmpty<Vec<u8>> {}

impl Sealed for String {}

impl Sealed for fixed::Body<'_> {}

impl<Ranges: Copy> Sealed for segments::raw::Data<'_, (), Ranges> {}

impl Sealed for request::Bytes<'_> {}

impl Sealed for &mut &[u8] {
    const COPY_INLINE: bool = true;
}

impl<N: buffer::raw::Length> Sealed for &mut hold::raw::Set<'_, &[u8], N> {
    const COPY_INLINE: bool = true;
}

impl Sealed for buffer::raw::Input<&mut storage::Shared<resident::State<'_>>, Range<usize>> {}

impl<Inline: Copy, Ranges: Copy> Sealed for &mut Option<segments::raw::Data<'_, Inline, Ranges>> {}

impl<Ranges: Copy> Sealed for segments::raw::View<'_, '_, Ranges> {}
