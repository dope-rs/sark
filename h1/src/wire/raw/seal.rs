use crate::wire;
use sark_core::request::{Values, Wire};

pub trait Seal<L> {}
impl<L: wire::raw::Line> Seal<L> for Wire {}
impl<L: wire::raw::Line, T> Seal<L> for Values<T> {}
