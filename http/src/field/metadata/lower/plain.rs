use core::mem;

use o3::buffer::{pool::packed, write::consume};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Name(usize),
    Value(usize),
    Layout([usize; 3]),
    Write(consume::Error),
}

impl From<packed::Error> for Error {
    fn from(error: packed::Error) -> Self {
        match error {
            packed::Error::Name(len) => Self::Name(len),
            packed::Error::Value(len) => Self::Value(len),
            packed::Error::Layout(layout) => Self::Layout(layout),
            packed::Error::Write(cause) => Self::Write(cause),
        }
    }
}

const _: () = assert!(mem::size_of::<Error>() == 4 * mem::size_of::<usize>());
