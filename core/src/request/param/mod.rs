use crate::request;
use ::std::borrow;

pub(super) mod of;
pub(super) mod segment;
pub(super) mod std;

/// how to read one request value and what to do when it is missing
pub trait Param<'a, M = ()>: Sized {
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid>;

    fn missing() -> Result<Self, request::Invalid> {
        Err(request::Invalid::Missing)
    }
}

impl<'a> Param<'a> for &'a [u8] {
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid> {
        Ok(text.raw())
    }
}

impl<'a> Param<'a> for borrow::Cow<'a, str> {
    #[inline(always)]
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid> {
        match text.word() {
            Some(word) => Ok(Self::Borrowed(word)),
            None => text.string(),
        }
    }
}
