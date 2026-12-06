use core::mem;

use o3::buffer::write::consume;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Name(usize),
    Value(usize),
    Layout([usize; 3]),
    Write(consume::Error),
}

const _: () = assert!(mem::size_of::<Error>() == 4 * mem::size_of::<usize>());
