use std::borrow::Cow;

use o3::{
    alloc::{self, array::Plan},
    buffer::storage::Shared,
};

use crate::field::{
    Name,
    storage::{Bytes, Constant, Static},
};

pub trait Sealed: AsRef<Self::View> {
    type View: Bytes + ?Sized;
}

impl<T: Constant> Sealed for Static<T> {
    type View = str;
}
impl Sealed for str {
    type View = [u8];
}
impl Sealed for String {
    type View = str;
}
impl Sealed for [u8] {
    type View = [u8];
}
impl<const N: usize> Sealed for [u8; N] {
    type View = [u8];
}
impl Sealed for Vec<u8> {
    type View = [u8];
}
impl Sealed for Shared {
    type View = [u8];
}
impl Sealed for crate::request::Bytes<'_> {
    type View = [u8];
}
impl Sealed for Cow<'_, str> {
    type View = str;
}
impl Sealed for Cow<'_, [u8]> {
    type View = [u8];
}
impl<T: Bytes + ?Sized> Sealed for &T {
    type View = T::View;
}
impl<T: Bytes + ?Sized> Sealed for Box<T> {
    type View = T;
}

pub(super) fn lower(name: Name<&[u8]>) -> Result<String, alloc::Exhausted> {
    let bytes = name.get();
    let block = Plan::from_slice(bytes).try_allocate(())?;
    let owned = block.init(|i| bytes[i].to_ascii_lowercase()).into_vec();
    // SAFETY: Name admits ASCII tokens, and ASCII lowercasing preserves UTF-8.
    Ok(unsafe { String::from_utf8_unchecked(owned) })
}
