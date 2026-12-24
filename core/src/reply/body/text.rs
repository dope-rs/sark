use crate::reply;
use o3::data::bytes::write;

/// an answer in plain text: `Text(("user ", id))`
pub struct Text<T>(pub T);

impl<T: reply::Phrase> reply::Body for Text<T> {
    const MEDIA: &'static reply::Media = &reply::PLAIN;
    const MOST: usize = T::MOST;

    #[inline(always)]
    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.run((head, self.0.text()));
        Ok(())
    }

    #[inline(always)]
    fn size(&self) -> Option<usize> {
        Some(self.0.size())
    }

    #[inline(always)]
    fn most(&self) -> usize {
        use o3::data::bytes::write::Phrase as _;
        self.0.text().most()
    }
}

impl<T: reply::Phrase> reply::Response for Text<T> {
    const MOST: usize = T::MOST;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}
