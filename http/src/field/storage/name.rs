use std::borrow::Cow;

use o3::alloc;

use crate::field::{
    self, Error,
    head::known,
    storage::{self, sealed},
};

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
        Error::check::<true, false>(name.as_bytes())?;
        Ok(Self(name))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn as_str(&self) -> &str {
        field::raw::name(self.borrow())
    }

    pub fn borrow(&self) -> Name<&[u8]> {
        Name(self.as_bytes())
    }
}

impl<T> Name<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<'a> Name<&'a [u8]> {
    pub const fn try_bytes(name: &'a [u8]) -> Result<Self, Error> {
        match Error::check::<true, false>(name) {
            Ok(()) => Ok(Self(name)),
            Err(cause) => Err(cause),
        }
    }

    pub const fn get(self) -> &'a [u8] {
        self.0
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
            sealed::lower(name).map_err(storage::Error::Allocation)?,
        )))
    }

    pub fn try_owned(self) -> Result<Name<String>, alloc::Exhausted> {
        Ok(Name(storage::try_own(self.0)?))
    }
}
