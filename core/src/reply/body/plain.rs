use crate::reply;
use o3::proof::width;

/// a value that answers as it stands, in JSON: a flag or a number
pub trait Plain: crate::Encode {}

impl<T: width::Bitwidth> Plain for T where [T]: reply::Numbers {}
impl Plain for bool {}
impl Plain for f32 {}
impl Plain for f64 {}
