use crate::flow;
use dope_fiber::ask;
use sark::request::multipart;

/// one part of a form
pub struct Field<'a> {
    pub(super) form: &'a mut multipart::Multipart,
    pub(super) part: multipart::Part,
}

impl Field<'_> {
    pub fn name(&self) -> &str {
        &self.part.name
    }

    pub fn file_name(&self) -> Option<&str> {
        self.part.file_name.as_deref()
    }

    pub fn content_type(&self) -> Option<&str> {
        self.part.content_type.as_deref()
    }

    pub fn chunk(&mut self) -> ask::Asked<flow::Chunk<'_, multipart::Multipart>> {
        flow::Chunk(self.form).into()
    }

    #[dope_fiber::fiber]
    pub async fn bytes(mut self) -> sark::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            bytes.extend_from_slice(chunk);
        }
        Ok(bytes)
    }

    #[dope_fiber::fiber]
    pub async fn text(self) -> sark::Result<String> {
        let text = String::from_utf8(self.bytes().await?);
        text.map_err(|_cause| sark::error!(400, "a part of the form is not UTF-8"))
    }
}
