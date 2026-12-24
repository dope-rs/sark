use crate::request;

/// the fallback when the type has no inherent `NUMBER`
pub trait Word {
    const NUMBER: bool = false;
}

impl<T> Word for request::By<T> {}
