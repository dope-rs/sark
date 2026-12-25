use crate::{head, reply};
use o3::data::bytes::write;
use std::borrow;

pub(super) mod json;
pub(super) mod phrase;
pub(super) mod plain;
pub(super) mod text;
pub(super) mod whole;

/// what stands behind a head, of one media type
pub trait Body<M = ()> {
    const MEDIA: &'static reply::Media;
    const MOST: usize = usize::MAX;
    const CODINGS: [head::Coding; 3] = head::Coding::ALL;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()>;

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        None
    }

    /// the room that a pen wants for it, `usize::MAX` if nobody knows
    #[inline(always)]
    fn most(&self) -> usize {
        self.size().unwrap_or(Self::MOST)
    }

    /// it is no shorter
    #[inline(always)]
    fn least(&self) -> usize {
        0
    }

    /// how long it will be, as near as anybody knows before it is written
    #[inline(always)]
    fn guess(&self) -> usize {
        self.least()
    }

    #[inline(always)]
    fn parts(&self, _: &mut reply::Sheet<'_>) -> Option<crate::Result<()>> {
        None
    }

    /// the text that it is already, if it goes out as it stands
    #[inline(always)]
    fn own(self) -> Result<Vec<u8>, Self>
    where
        Self: Sized,
    {
        Err(self)
    }
}

#[diagnostic::do_not_recommend]
impl<T: reply::Plain> Body for T {
    const MEDIA: &'static reply::Media = &reply::JSON;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.json(&self, head)
    }

    #[inline(always)]
    fn least(&self) -> usize {
        crate::Encode::least(self)
    }

    #[inline(always)]
    fn guess(&self) -> usize {
        crate::Encode::guess(self)
    }
}

impl Body for &str {
    const MEDIA: &'static reply::Media = &reply::PLAIN;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.run((head, self));
        Ok(())
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        Some(self.len())
    }
}

impl Body for String {
    const MEDIA: &'static reply::Media = &reply::PLAIN;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        self.as_str().write(out, head)
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        Some(self.len())
    }

    #[inline(always)]
    fn own(self) -> Result<Vec<u8>, Self> {
        Ok(self.into_bytes())
    }
}

impl Body for borrow::Cow<'_, str> {
    const MEDIA: &'static reply::Media = &reply::PLAIN;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        self.as_ref().write(out, head)
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        Some(self.len())
    }

    #[inline(always)]
    fn own(self) -> Result<Vec<u8>, Self> {
        match self {
            Self::Owned(text) => Ok(text.into_bytes()),
            text => Err(text),
        }
    }
}

impl<T: crate::Encode> Body for &[T] {
    const MEDIA: &'static reply::Media = T::LIST;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        match T::bytes(self) {
            Some(bytes) => {
                out.run((head, bytes));
                Ok(())
            }
            None => out.json(self, head),
        }
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        T::bytes(self).map(<[u8]>::len)
    }

    fn parts(&self, out: &mut reply::Sheet<'_>) -> Option<crate::Result<()>> {
        Some(self.write(out, ""))
    }
}

impl<T: crate::Encode> Body for Vec<T> {
    const MEDIA: &'static reply::Media = T::LIST;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        self.as_slice().write(out, head)
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        self.as_slice().size()
    }

    #[inline(always)]
    fn own(self) -> Result<Vec<u8>, Self> {
        T::own(self)
    }
}

impl<T: crate::Encode, const N: usize> Body for [T; N] {
    const MEDIA: &'static reply::Media = T::LIST;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        self.as_slice().write(out, head)
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        self.as_slice().size()
    }
}
