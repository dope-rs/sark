use std::borrow::Cow;

use o3::alloc;

use crate::field::{Error, head::known, storage};

/// An owned or borrowed HTTP field name validated before storage.
#[repr(transparent)]
#[derive(Copy, Debug, PartialEq, Eq)]
pub struct Name<T>(pub(in crate::field) T);

impl<T: Copy> Clone for Name<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: storage::Bytes> Name<T> {
    pub fn new(name: T) -> Result<Self, Error> {
        Name::try_bytes(name.as_bytes())?;
        Ok(Self(name))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl<T: storage::Text> Name<T> {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn borrow(&self) -> Name<&str> {
        Name(self.as_str())
    }
}

impl<T> Name<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<'a> Name<&'a str> {
    pub const fn try_bytes(name: &'a [u8]) -> Result<Self, Error> {
        match super::ascii::<{ super::TOKEN }>(name) {
            Ok(text) => Ok(Self(text)),
            Err(cause) => Err(cause),
        }
    }

    pub const fn get(self) -> &'a [u8] {
        self.0.as_bytes()
    }
}

impl Name<Cow<'_, str>> {
    pub const CONTENT_TYPE: Self = Self(Cow::Borrowed(known::CONTENT_TYPE));

    pub fn try_copy(name: &[u8]) -> Result<Self, storage::Error> {
        if let Some(known) = known::NAMES.get(name) {
            return Ok(Self(Cow::Borrowed(known)));
        }
        let name = Name::try_bytes(name).map_err(storage::Error::Syntax)?;
        Ok(Self(Cow::Owned(
            alloc::Global
                .try_lower(name.as_str())
                .map_err(storage::Error::Allocation)?,
        )))
    }

    pub fn try_owned(self) -> Result<Name<String>, alloc::Exhausted> {
        Ok(Name(super::try_own(self.0)?))
    }
}
