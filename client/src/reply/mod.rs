use o3::{buffer::segments, mem::Rejected};

use crate::{exchange::capacity, protocol::response};

pub mod decode;
mod sealed;

pub use sealed::scoped::Scoped;

/// A filtered borrowed view over retained incoming response fields.
pub struct Headers<'a, 'd> {
    fields: &'a response::Fields<'d>,
    omitted: bool,
}

impl<'a> Headers<'a, '_> {
    pub fn get(&self, name: impl AsRef<str>) -> Option<&'a [u8]> {
        let name = name.as_ref();
        let bytes = name.as_bytes();
        if self.omitted
            && (bytes.eq_ignore_ascii_case(b"content-encoding")
                || bytes.eq_ignore_ascii_case(b"content-length"))
        {
            None
        } else {
            self.fields.get(name)
        }
    }
}

fn segment_error<T>(rejected: Rejected<T, segments::Error>) -> crate::Error {
    crate::Error::Capacity(capacity::Error::ResponseSegments(rejected.discard()))
}
