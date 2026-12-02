use sark_core::request::Head;
use sark_http::{
    field::metadata::packed,
    request::{Form, Source},
};

/// Borrowed HTTP/2 fields and body from their original owners.
pub struct Request<'req, O: Source + 'req = &'req [u8], B = ()> {
    head: &'req Head<packed::Decoded<O>>,
    pub body: B,
}

impl<'req, O: Source + 'req, B> Request<'req, O, B> {
    pub(super) fn new(head: &'req Head<packed::Decoded<O>>, body: B) -> Self {
        Self { head, body }
    }

    pub fn header(&self, name: &[u8]) -> Option<&'req [u8]> {
        self.head.owner().get(name)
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
}
