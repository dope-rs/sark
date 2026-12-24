use crate::reply;
use o3::data::bytes::write;

pub struct Html<T>(pub T);

impl<T: tent::Template<Error: Into<crate::Error>>> reply::Body for Html<T> {
    const MEDIA: &'static reply::Media = &reply::HTML;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> crate::Result<()> {
        out.run(head);
        let Ok(page) = self.0.write(out);
        page.map_err(Into::into)
    }

    /// most pages have four figures
    fn guess(&self) -> usize {
        1000
    }
}

impl<T: tent::Template<Error: Into<crate::Error>>> reply::Response for Html<T> {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.write(self)
    }
}
