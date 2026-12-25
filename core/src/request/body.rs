use crate::{head, reply};
use dope::timer;
use o3::data::bytes::write;
use std::{ops, rc};

#[derive(Clone, Copy)]
pub struct Body<'a> {
    bytes: &'a [u8],
    pub(super) kept: Option<&'a rc::Rc<head::Kept>>,
    age: timer::Span,
}

impl<'a> head::Fields<'a> for Body<'a> {
    type Slots = ();
    type Held = head::Own<()>;
}

impl<'a> Body<'a> {
    /// of a request without one, or as long as it has not come
    pub const NONE: Self = Self::new(b"");

    pub const fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            kept: None,
            age: timer::Span::ZERO,
        }
    }

    pub const fn after(self, age: timer::Span) -> Self {
        Self { age, ..self }
    }

    pub fn get(self) -> &'a [u8] {
        self.bytes
    }

    pub const fn age(self) -> timer::Span {
        self.age
    }
}

impl<'a> From<&'a rc::Rc<head::Kept>> for Body<'a> {
    fn from(kept: &'a rc::Rc<head::Kept>) -> Self {
        Self {
            kept: Some(kept),
            ..Self::new(kept.body())
        }
    }
}

impl ops::Deref for Body<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.bytes
    }
}

impl reply::Body for Body<'_> {
    const MEDIA: &'static reply::Media = &reply::BYTES;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        self.bytes.write(out, head)
    }

    fn size(&self) -> Option<usize> {
        Some(self.bytes.len())
    }
}

impl reply::Response for Body<'_> {
    const ECHOES: bool = true;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use crate::reply::Load;
        match self.kept {
            Some(kept) => out.load(&reply::BYTES, Load::Kept(kept.clone())),
            None => out.page().echo(self.bytes),
        }
    }
}
