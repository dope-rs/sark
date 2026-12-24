use crate::{head, request};
use o3::proof::{outcome, width};

/// where the pairs of a query stand, in letters or in the code of HTTP/2 and HTTP/3
pub trait Source<'a> {
    /// goes behind `name=` if the pair in front begins so
    fn open(&mut self, name: &[u8]) -> Result<(), outcome::Dry>;

    /// the number that stands there as nearly all spell it, and on to the next pair
    fn number<T>(&mut self) -> Option<T>
    where
        T: width::Bitwidth,
        T::Naked: TryFrom<i64>;

    fn flag(&mut self) -> Option<bool>;

    /// a value in another spelling, `Free` if only letters can tell it
    fn late<T: request::Param<'a, M>, M>(&mut self) -> head::Slot<T>;

    /// the plain letters in front of a value, and all of it
    fn field(&mut self) -> Option<(&'a str, &'a [u8])>;

    #[inline(always)]
    fn value(&mut self) -> Option<request::Text<'a>> {
        let (word, bytes) = self.field()?;
        Some(if word.len() == bytes.len() {
            request::Text::Plain(word)
        } else {
            use crate::request::Code;
            request::Text::new(bytes, Code::Form)
        })
    }
}
