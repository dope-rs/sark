use crate::json;

/// a number as it is written, whatever its size
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Number<'a>(&'a str);

impl<'a> Number<'a> {
    pub(super) const fn new(letters: &'a str) -> Self {
        Self(letters)
    }

    pub const fn as_str(&self) -> &'a str {
        self.0
    }
}

impl<'a> crate::Decode<'a> for Number<'a> {
    fn decode(from: &mut json::Reader<'a>) -> Result<Self, json::Error> {
        from.place.digits().map(Self)
    }
}

impl crate::Encode for Number<'_> {
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.raw(self.0);
    }
}
