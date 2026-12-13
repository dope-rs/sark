use std::borrow::Cow;

use o3::alloc::{self, Global};

use crate::{
    field::{Error, storage, storage::encoded},
    h1::field,
};

/// An owned or borrowed HTTP field value validated before storage.
#[repr(transparent)]
#[derive(Copy, Debug, PartialEq, Eq)]
pub struct Value<T>(pub(in crate::field) T);

impl<T: Copy> Clone for Value<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: storage::Bytes> Value<T> {
    pub fn new(value: T) -> Result<Self, Error> {
        Error::check(value.as_bytes())?;
        Ok(Self(value))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn borrow(&self) -> Value<&[u8]> {
        Value(self.as_bytes())
    }
}

impl<T> Value<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<'a> Value<&'a [u8]> {
    pub const fn try_bytes(value: &'a [u8]) -> Result<Self, Error> {
        match Error::check(value) {
            Ok(()) => Ok(Self(value)),
            Err(cause) => Err(cause),
        }
    }

    pub const fn try_visible(value: &'a [u8]) -> Result<Self, Error> {
        const SET: u128 = ((1 << 95) - 1) << b' ';
        match super::ascii::<SET>(value) {
            Ok(_) => Ok(Self(value)),
            Err(cause) => Err(cause),
        }
    }

    pub const fn get(self) -> &'a [u8] {
        self.0
    }
}

impl Value<Cow<'_, [u8]>> {
    pub fn try_copy(value: &[u8]) -> Result<Self, storage::Error> {
        Error::check(value).map_err(storage::Error::Syntax)?;
        Ok(Self(Cow::Owned(
            Global
                .try_copy(value)
                .map_err(storage::Error::Allocation)?
                .into_vec(),
        )))
    }

    pub(crate) fn try_entry(field: field::Entry<'_>) -> Result<Self, alloc::Exhausted> {
        Ok(Self(Cow::Owned(Global.try_copy(field.value())?.into_vec())))
    }
}

impl Value<Cow<'_, str>> {
    pub fn try_owned(self) -> Result<Value<String>, alloc::Exhausted> {
        Ok(Value(super::try_own(self.0)?))
    }
}

impl<T: storage::Text> Value<T> {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl<T: storage::Bytes> encoded::Encoded for Value<T> {}
