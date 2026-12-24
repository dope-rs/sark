use crate::reply;

/// a text with its place in the purse: all that a row keeps of an answer, and all that a wire sends
///
/// ```compile_fail,E0277
/// fn keep(text: sark::reply::Load) -> sark::reply::Owed {
///     text.into()
/// }
/// ```
#[derive(Clone)]
pub struct Owed(pub(super) reply::Load);

impl AsRef<[u8]> for Owed {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl From<&'static [u8]> for Owed {
    fn from(text: &'static [u8]) -> Self {
        Self(reply::Load::Fixed(text))
    }
}
