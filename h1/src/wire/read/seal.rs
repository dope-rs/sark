use sark_core::request::{Values, Wire};

pub trait Seal<L> {}
impl<L: super::Line> Seal<L> for Wire {}
impl<L: super::Line, T> Seal<L> for Values<T> {}
