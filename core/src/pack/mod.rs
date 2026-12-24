//! how heads are packed: integers, the code of Huffman, the fixed tables of HPACK and QPACK, and the rows of a block

mod coded;
mod full;
pub mod hpack;
mod huffman;
mod integer;
mod length;
mod marks;
mod places;
pub mod qpack;
pub mod rows;

pub use coded::Coded;
pub use full::Full;
pub use huffman::Huffman;
pub use integer::Integer;
pub use length::Length;
pub use marks::Marks;
pub use places::Places;
