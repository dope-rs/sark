pub(in crate::json) mod escape;
pub(in crate::json) mod proofs;

use o3::buffer::storage;

use crate::json::{self, Bytes, Result, Token, input, parsing::Depth};
use crate::request;

pub trait Owner {}
pub trait Text {}
pub trait Source {}

pub trait Inline<const PLAIN: bool> {
    fn token<const N: usize>(self) -> Result<Token<N>>;
}

impl<S: json::Source> Inline<true> for (S, &mut usize) {
    fn token<const N: usize>(self) -> Result<Token<N>> {
        let (source, index) = self;
        let content = input::inline_plain(source.input(), index, Token::<N>::CAPACITY)?;
        Token::from_slice(content.bytes())
    }
}

impl<S: json::Source> Inline<false> for (S, &mut usize, Depth) {
    fn token<const N: usize>(self) -> Result<Token<N>> {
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
