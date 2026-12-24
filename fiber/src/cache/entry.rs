use sark::{json, reply};
use std::rc;

/// an answer that a cache gave, or has just been given
#[derive(Clone, Debug)]
pub struct Entry {
    text: rc::Rc<Vec<u8>>,
    media: &'static reply::Media,
    is_fresh: bool,
}

impl Entry {
    pub(crate) const fn new(
        text: rc::Rc<Vec<u8>>,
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
        Reader::parse(&self.text)
    }
}

impl reply::Response for Entry {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        use sark::reply::Load;
        out.load(self.media, Load::Own(self.text))
    }
}
