use crate::http::field::metadata::{hpack::huffman::decoder, map::record};
pub mod block;
pub mod hpack;
#[doc(hidden)]
pub mod integer;
#[doc(hidden)]
pub mod lower;
pub mod map;
pub mod packed;
#[doc(hidden)]
pub mod section;
pub mod strings;

type Decoded<S, E> = Result<(S, usize), (decoder::DecodeError<E>, decoder::Progress)>;

pub trait Metadata {
    type Iter<'a>: Clone + Iterator<Item = record::Entry<'a>>
    where
        Self: 'a;

    fn fields(&self) -> Self::Iter<'_>;
}

const fn is_equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}
