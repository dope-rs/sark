use std::num::NonZero;

use o3::buffer::{
    storage::inline,
    write::{Sink as _, consume},
};

use crate::{Error, Plain, Raw, bytes::sealed::Inline};

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Token<const N: usize>(inline::Bytes<N>);

impl<const N: usize> Token<N> {
    pub(crate) const CAPACITY: u8 = {
        assert!(N <= u8::MAX as usize);
        N as u8
    };

    pub fn plain(source: impl Inline<true>) -> crate::Result<Plain<Self>> {
        source.token().map(Plain::admitted)
    }

    pub fn raw(source: impl Inline<false>) -> crate::Result<Raw<Self>> {
        source.token().map(Raw::admitted)
    }

    pub(crate) fn from_slice(bytes: &[u8]) -> crate::Result<Self> {
        inline::Bytes::from_slice(bytes)
            .map(Self)
            .map_err(Error::Token)
    }

    pub(crate) fn extend(&mut self, bytes: &[u8]) -> crate::Result<()> {
        self.0
            .write_slice(bytes)
            .map_err(|_short| Error::Token(consume::Error::empty(NonZero::<usize>::MIN)))
    }
}

impl<const N: usize> AsRef<[u8]> for Token<N> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}
