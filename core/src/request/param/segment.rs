use crate::{json, reply, request};
use o3::data::bytes::write;

#[derive(Debug, PartialEq, Eq)]
pub struct Segment<const N: usize>(String);

impl<const N: usize> Segment<N> {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<const N: usize> AsRef<[u8]> for Segment<N> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl<const N: usize> request::Param<'_> for Segment<N> {
    fn parse(text: request::Text<'_>) -> Result<Self, request::Invalid> {
        use std::borrow::Cow;
        let value = text.parse::<Cow<'_, str>, _>()?;
        if value.len() > N {
            return Err(request::Invalid::Long);
        }
        Ok(Self(value.into_owned()))
    }
}

impl<const N: usize> reply::Phrase for Segment<N> {
    fn text(&self) -> impl write::Phrase {
        self.as_str()
    }
}

impl<const N: usize> crate::Encode for Segment<N> {
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(self.as_str());
    }
}
