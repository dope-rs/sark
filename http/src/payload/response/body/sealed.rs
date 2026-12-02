use o3::buffer::{resident, segments, storage};

use crate::{payload::fixed, request};

pub trait Sealed {}

impl Sealed for [u8; 0] {}
impl Sealed for &[u8] {}
impl Sealed for &str {}
impl Sealed for Vec<u8> {}
impl Sealed for storage::NonEmpty<Vec<u8>> {}
impl Sealed for String {}
impl Sealed for storage::Owned {}
impl Sealed for storage::Shared {}
impl Sealed for fixed::Body<'_> {}
impl Sealed for storage::Shared<resident::State<'_>> {}
impl<Ranges: Copy> Sealed for segments::raw::Data<'_, (), Ranges> {}
impl Sealed for request::Bytes<'_> {}

impl Sealed for &mut &[u8] {}
impl<'ranges, 'bytes, N: o3::buffer::raw::Length> Sealed
    for &mut o3::buffer::hold::raw::Set<'ranges, &'bytes [u8], N>
{
}
impl Sealed for &mut storage::Shared<resident::State<'_>> {}
impl Sealed for o3::buffer::raw::Input<&mut storage::Shared<resident::State<'_>>, core::ops::Range<usize>> {}

impl<Inline: Copy, Ranges: Copy> Sealed for &mut Option<segments::raw::Data<'_, Inline, Ranges>> {}
impl<Ranges: Copy> Sealed for o3::buffer::segments::raw::View<'_, '_, Ranges> {}
