use crate::request;

/// a value read by `FromStr`
pub enum Std {}

impl<'a, T: std::str::FromStr> request::Param<'a, Std> for T {
    #[inline(always)]
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid> {
        match text.word() {
            Some(word) => plain(word),
            None => coded(text),
        }
    }
}

#[inline(always)]
fn plain<T: std::str::FromStr>(word: &str) -> Result<T, request::Invalid> {
    word.parse().map_err(|_bad| wrong(word))
}

#[inline(never)]
fn coded<T: std::str::FromStr>(text: request::Text<'_>) -> Result<T, request::Invalid> {
    plain(&text.string()?)
}

#[cold]
const fn wrong(text: &str) -> request::Invalid {
    if text.is_empty() {
        request::Invalid::Missing
    } else {
        request::Invalid::Type
    }
}
