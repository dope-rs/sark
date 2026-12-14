use crate::json::{Frame, Plain, Raw, Text};

pub trait Sealed {}
impl<T> Sealed for Text<T> {}
impl<T> Sealed for Frame<T> {}
impl<T> Sealed for Plain<T> {}
impl<T> Sealed for Raw<T> {}
