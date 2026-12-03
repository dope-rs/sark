use crate::request::{Values, Wire};
use sark_http::field::metadata::packed;

pub trait Seal {}

impl Seal for Wire {}
impl Seal for packed::Decoded {}
impl<T> Seal for Values<T> {}
