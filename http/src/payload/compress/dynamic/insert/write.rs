use crate::field::metadata::block::{self, buffer::Scanner};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Capacity { required: usize, limit: usize },
    Length { len: usize, additional: usize },
}

const _: () = assert!(core::mem::size_of::<Error>() <= 3 * core::mem::size_of::<usize>());

pub trait Phase: Scanner {
    #[doc(hidden)]
    fn scan<'a>(name: &'a mut block::Scan, value: &'a mut block::Value) -> &'a mut Self;
}

impl Phase for block::Scan {
    fn scan<'a>(name: &'a mut block::Scan, _value: &'a mut block::Value) -> &'a mut Self {
        name
    }
}

impl Phase for block::Value {
    fn scan<'a>(_name: &'a mut block::Scan, value: &'a mut block::Value) -> &'a mut Self {
        value
    }
}
