use crate::http::field::base64::{Error, shape::Shape};

/// Borrowed standard Base64 text.
#[derive(Clone, Copy)]
pub struct Encoded<'a>(&'a [u8]);

impl<'a> Encoded<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub fn decoded_len(self) -> Result<usize, Error> {
        Ok(Shape::new(self.0)?.decoded())
    }

    pub fn validate(self) -> Result<usize, Error> {
        let shape = Shape::new(self.0)?;
        shape.check()?;
        Ok(shape.decoded())
    }
}
