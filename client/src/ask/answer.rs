use sark::{head, json};
use std::rc;

/// what the peer said to one request
#[derive(Debug)]
pub struct Answer<'a> {
    pub status: sark::Status,
    pub lines: head::Lines<'a>,
    pub body: &'a [u8],
    pub attempts: u8,
    pub(crate) origin: Option<rc::Rc<crate::Origin>>,
}

impl<'a> Answer<'a> {
    pub fn error_for_status(self) -> Result<Self, crate::Error> {
        if !self.status.is_error() {
            return Ok(self);
        }
        use crate::{Fault, Miss};
        Err(crate::Error {
            attempts: self.attempts,
            origin: self.origin,
            ..Miss::Open(Fault::Status(self.status)).into()
        })
    }

    pub fn header(&self, name: &str) -> Option<&'a str> {
        let mut lines = self.lines;
        let (_, text) = Iterator::find(&mut lines, |(key, _value)| key.is_named(name))?;
        std::str::from_utf8(text.raw()).ok()
    }

    pub fn text(&self) -> Result<&'a str, std::str::Utf8Error> {
        std::str::from_utf8(self.body)
    }

    pub fn json<T: sark::Decode<'a, M>, M>(&self) -> Result<T, json::Error> {
        use sark::json::Reader;
        Reader::parse(self.body)
    }
}
