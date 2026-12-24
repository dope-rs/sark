use crate::request;
use o3::proof::{range, width};
use std::marker;

/// an optional or bounded value read through its inner type
pub struct Of<M>(marker::PhantomData<M>);

impl<'a, M, T: request::Param<'a, M>> request::Param<'a, Of<M>> for Option<T> {
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid> {
        T::parse(text).map(Some)
    }

    fn missing() -> Result<Self, request::Invalid> {
        Ok(None)
    }
}

impl<'a, M, T, C> request::Param<'a, Of<M>> for range::Fitted<T, C>
where
    T: request::Param<'a, M> + width::Bitwidth,
    C: range::Clause,
{
    fn parse(text: request::Text<'a>) -> Result<Self, request::Invalid> {
        match Self::try_new(text.parse::<T, M>()?) {
            Ok(fitted) => Ok(fitted),
            Err(_outside) => Err(request::Invalid::Range),
        }
    }
}
