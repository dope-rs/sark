use dope_manifold::io;
use std::task;

/// the preface of HTTP/2 has come and is taken off
pub struct Preface(());

impl Preface {
    pub(crate) const TEXT: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    /// none if the peer speaks something else
    pub fn take(input: &mut io::Input<'_>) -> task::Poll<Option<Self>> {
        if input.bytes().starts_with(Self::TEXT) {
            input.take(Self::TEXT.len());
            task::Poll::Ready(Some(Self(())))
        } else if Self::TEXT.starts_with(input.bytes()) {
            task::Poll::Pending
        } else {
            task::Poll::Ready(None)
        }
    }
}
