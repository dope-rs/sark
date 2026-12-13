use crate::http::field::metadata::block::{self, buffer::Scanner};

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
