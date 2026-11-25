use o3::buffer::{resident, segments};
use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::conn::output::WritePayload;

pub trait Sealed {}

impl Sealed for WritePayload<'_> {}
impl Sealed for Vec<u8> {}
impl Sealed for Chunk<'_> {}
impl Sealed for segments::Shape<resident::Shared<'_>> {}
impl Sealed for segments::Nonempty<resident::Shared<'_>> {}
