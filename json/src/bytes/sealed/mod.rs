pub(crate) mod escape;
pub(crate) mod proofs;

use o3::buffer::storage;
use sark_http::request;

use crate::{Bytes, Token, input, parsing::Depth};

pub trait Owner {}
pub trait Text {}
pub trait Source {}

pub trait Inline<const PLAIN: bool> {
    fn token<const N: usize>(self) -> crate::Result<Token<N>>;
}

impl<S: crate::Source> Inline<true> for (S, &mut usize) {
    fn token<const N: usize>(self) -> crate::Result<Token<N>> {
        let (source, index) = self;
        let content = input::inline_plain(source.input(), index, Token::<N>::CAPACITY)?;
        Token::from_slice(content.bytes())
    }
}

impl<S: crate::Source> Inline<false> for (S, &mut usize, Depth) {
    fn token<const N: usize>(self) -> crate::Result<Token<N>> {
        let (source, index, depth) = self;
        let input = source.input();
        let range = input::inline_depth(input, index, Token::<N>::CAPACITY, depth)?;
        Token::from_slice(&input[range])
    }
}

impl Owner for &[u8] {}
impl<const N: usize> Owner for &[u8; N] {}
impl Owner for &str {}
impl Owner for String {}
impl Owner for Vec<u8> {}
impl Owner for storage::Shared {}
impl Owner for request::Bytes<'_> {}
impl Owner for Bytes<'_> {}
impl<const N: usize> Owner for Token<N> {}
impl Text for str {}
impl Text for String {}
impl Text for Token<0> {}
impl Source for &[u8] {}
impl Source for &storage::Shared {}
