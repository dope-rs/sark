use crate::{
    http::field::metadata::packed,
    request::{Values, Wire},
};

pub trait Seal {}

impl Seal for Wire {}
impl Seal for packed::Decoded {}
impl<T> Seal for Values<T> {}
