use crate::head;

/// what a page is found by
#[derive(Clone, Copy, Debug)]
pub enum Found<'a> {
    /// one of the paths of a program, and the number that ends it
    Known(&'static head::Path, i64),
    Text(&'a [u8]),
}

impl<'a> Found<'a> {
    pub const fn text(self) -> &'a [u8] {
        match self {
            Self::Known(path, _) => path.text.as_bytes(),
            Self::Text(path) => path,
        }
    }
}
