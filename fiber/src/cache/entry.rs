use o3::data::bytes::write;
use sark::{json, reply};
use std::fmt;

/// an answer that a cache gave, or has just been given
#[derive(Clone)]
pub struct Entry {
    text: reply::Load,
    media: &'static reply::Media,
    is_fresh: bool,
}

impl Entry {
    pub(crate) const fn new(
        text: reply::Load,
        media: &'static reply::Media,
        is_fresh: bool,
    ) -> Self {
        Self {
            text,
            media,
            is_fresh,
        }
    }

    /// it was not there and has been made for this request
    pub const fn is_fresh(&self) -> bool {
        self.is_fresh
    }

    /// the value it was written from, if that was JSON
    pub fn json<'a, T: sark::Decode<'a, M>, M>(&'a self) -> Result<T, json::Error> {
        use sark::json::Reader;
        Reader::parse(self.text.as_ref())
    }
}

impl fmt::Debug for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry")
            .field("size", &self.text.as_ref().len())
            .field("is_fresh", &self.is_fresh)
            .finish_non_exhaustive()
    }
}

impl crate::Piece<()> for Entry {
    fn media(&self) -> &'static reply::Media {
        self.media
    }

    fn size(&self) -> Option<usize> {
        Some(self.text.as_ref().len())
    }

    fn write(
        self,
        out: &mut reply::Sheet<'_>,
        head: impl write::Phrase,
    ) -> sark::Result<Option<reply::Load>> {
        use crate::flow::left::Left;
        Ok(Left::keep(self.text, out, head))
    }
}

impl reply::Response for Entry {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.load(self.media, self.text)
    }
}
