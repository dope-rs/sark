use crate::Cursor;
use sark_core::http::h1::head::line;

pub trait Sealed {}

impl Sealed for line::Request<&mut Cursor<'_, '_>> {}
