use std::borrow::Cow;

use o3::buffer::storage::Shared;

use crate::http::field::storage::{Bytes, Constant, Static};

pub trait Owner: AsRef<Self::View> {
    type View: Bytes + ?Sized;
}

impl<T: Constant> Owner for Static<T> {
    type View = str;
}
impl Owner for str {
    type View = [u8];
}
impl Owner for String {
    type View = str;
}
impl Owner for [u8] {
    type View = [u8];
}
impl<const N: usize> Owner for [u8; N] {
    type View = [u8];
}
impl Owner for Vec<u8> {
    type View = [u8];
}
impl Owner for Shared {
    type View = [u8];
}
impl Owner for crate::request::Bytes<'_> {
    type View = [u8];
}
impl Owner for Cow<'_, str> {
    type View = str;
}
impl Owner for Cow<'_, [u8]> {
    type View = [u8];
}
impl<T: Bytes + ?Sized> Owner for &T {
    type View = T::View;
}
impl<T: Bytes + ?Sized> Owner for Box<T> {
    type View = T;
}
