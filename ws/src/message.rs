use sark::json;
use std::borrow;

#[derive(Debug, Eq, PartialEq)]
pub enum Message<'a> {
    Text(borrow::Cow<'a, str>),
    Binary(borrow::Cow<'a, [u8]>),
}

impl Message<'_> {
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            Self::Binary(_) => None,
        }
    }

    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    pub fn json<'a, T: sark::Decode<'a>>(&'a self) -> Result<T, json::Error> {
        use sark::json::Reader;
        Reader::parse(self.bytes())
    }

    pub fn into_owned<'a>(self) -> Message<'a> {
        match self {
            Self::Text(text) => Message::Text(text.into_owned().into()),
            Self::Binary(bytes) => Message::Binary(bytes.into_owned().into()),
        }
    }
}
