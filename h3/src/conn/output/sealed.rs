use std::convert::Infallible;

use o3::buffer::segments;
use sark_core::http::payload::response::dispatch::chunk::Chunk;

use dope_quic::stream::send::Buffer;

pub trait Sealed {}

impl Sealed for Buffer<'_> {}
impl Sealed for Vec<u8> {}
impl Sealed for Chunk<'_> {}
impl Sealed for segments::raw::Data<'_, (), Infallible> {}
impl Sealed for &mut Option<segments::raw::Data<'_, (), Infallible>> {}
