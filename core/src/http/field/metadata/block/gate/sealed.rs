use crate::http::field::metadata::block::{Plan, Response};

pub trait Sealed {
    type Request<T: Default>: Default + AsRef<[T]> + AsMut<[T]>;
}

impl Sealed for Plan {
    type Request<T: Default> = [T; 1];
}

impl Sealed for Response {
    type Request<T: Default> = [T; 0];
}
