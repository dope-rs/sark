use o3::buffer::{resident, segments::Source, storage};

use crate::{
    payload::fixed,
    request,
    request::body,
};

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
impl Sealed for resident::Shared<'_> {}
impl Sealed for Source<'_> {}
impl Sealed for request::Bytes<'_> {}
impl Sealed for request::Segments<'_> {}
impl Sealed for body::Ref<'_, '_> {}
