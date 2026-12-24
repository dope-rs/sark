use crate::{json, reply, request};
use o3::data::bytes::write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hex<const N: usize>(pub [u8; N]);

impl<const N: usize> request::Param<'_> for Hex<N> {
    fn parse(text: request::Text<'_>) -> Result<Self, request::Invalid> {
        let (pairs, rest) = text.raw().as_chunks::<2>();
        if pairs.len() != N || !rest.is_empty() {
            return Err(request::Invalid::Type);
        }
        let mut bytes = [0; N];
        for (byte, digits) in bytes.iter_mut().zip(pairs) {
            use crate::http::pair;
            *byte = pair(*digits)?;
        }
        Ok(Self(bytes))
    }
}

impl<const N: usize> reply::Value for Hex<N> {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        use crate::reply::Phrase as _;
        out.run(self.text());
    }
}

impl<const N: usize> reply::Phrase for Hex<N> {
    const MOST: usize = 2 * N;

    fn text(&self) -> impl write::Phrase {
        use o3::proof::decimal::Printer;
        self.0.map(Printer::<u8>::hex)
    }
}

impl<const N: usize> crate::Encode for Hex<N> {
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.raw("\"");
        out.number(*self);
        out.raw("\"");
    }
}
