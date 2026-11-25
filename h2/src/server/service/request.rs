use sark_core::request::Head;
use sark_http::{
    field::metadata::packed,
    request::{Form, body::Ref},
};

/// Borrowed HTTP/2 fields and body from their original owners.
pub struct Request<'req, 'd: 'req> {
    head: &'req Head<packed::Decoded<&'req [u8]>>,
    body: Ref<'req, 'd>,
}

impl<'req, 'd: 'req> Request<'req, 'd> {
    pub(super) fn new<'head: 'req>(
        head: &'req Head<packed::Decoded<&'head [u8]>>,
        body: Ref<'req, 'd>,
    ) -> Self {
        Self { head, body }
    }

    pub fn header(&self, name: &[u8]) -> Option<&'req [u8]> {
        self.head.owner().iter()
            .find(|field| field.name == name)
            .map(|field| field.value)
    }

    pub fn path(&self) -> Option<&'req [u8]> {
        match self.head.form() {
            Form::Authority => None,
            _ => Some(self.head.borrow().path()),
        }
    }

    pub fn authority(&self) -> Option<&'req [u8]> {
        self.head.borrow().authority()
    }

    pub const fn body(&self) -> Ref<'req, 'd> {
        self.body
    }

    pub const fn body_len(&self) -> usize {
        self.body.len()
    }
}
