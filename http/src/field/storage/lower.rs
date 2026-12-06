use std::{borrow::Cow, marker::PhantomData};

use o3::alloc;

use crate::{
    field::{self, Error, Name, head::known, storage},
    h1::field::Entry,
    payload::response::headers::{self, Application},
};
use storage::sealed;

/// An immutable lowercase HTTP field name admitted for outgoing protocols.
#[repr(transparent)]
#[derive(Debug, PartialEq, Eq)]
pub struct Lower<T, Scope = ()>(T, PhantomData<fn() -> Scope>);

impl<T: Copy, Scope> Copy for Lower<T, Scope> {}

impl<T: Copy, Scope> Clone for Lower<T, Scope> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: storage::Bytes> field::Lower<T> {
    pub fn new(name: T) -> Result<Self, Error> {
        field::Lower::try_bytes(name.as_bytes())?;
        Ok(Self::admitted(name))
    }
}

impl<T: storage::Bytes, Scope> Lower<T, Scope> {
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn borrow(&self) -> Lower<&[u8], Scope> {
        Lower::admitted(self.0.as_bytes())
    }
}

impl<T: storage::Text, Scope> Lower<T, Scope> {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl<T, Scope> Lower<T, Scope> {
    const fn admitted(owner: T) -> Self {
        Self(owner, PhantomData)
    }
}

impl<T: storage::Bytes> field::raw::Admit<T> for field::Lower<T> {
    /// # Safety
    /// These exact immutable bytes must already prove a nonempty lowercase HTTP token.
    unsafe fn from_raw(owner: T) -> Self {
        Self::admitted(owner)
    }
}

impl<T> field::Lower<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<'a> field::Lower<&'a [u8]> {
    pub const fn try_bytes(name: &'a [u8]) -> Result<Self, Error> {
        if name.is_empty() {
            return Err(Error::Empty);
        }
        let mut index = 0;
        while index < name.len() {
            let byte = name[index];
            if !Error::is_name_byte(byte) || byte.is_ascii_uppercase() {
                return Err(Error::InvalidByte { index, byte });
            }
            index += 1;
        }
        Ok(Self::admitted(name))
    }

    const fn is_managed(self) -> bool {
        matches!(
            self.0,
            b"date"
                | b"server"
                | b"content-length"
                | b"connection"
                | b"transfer-encoding"
                | b"keep-alive"
                | b"proxy-connection"
                | b"upgrade"
                | b"te"
        )
    }
}

impl<'a, Scope> Lower<&'a [u8], Scope> {
    pub const fn get(self) -> &'a [u8] {
        self.0
    }
}

impl<'a> field::Lower<Cow<'a, [u8]>> {
    pub const fn borrowed(name: field::Lower<&'a [u8]>) -> Self {
        Self::admitted(Cow::Borrowed(name.0))
    }
}

impl<'a> TryFrom<Name<&'a [u8]>> for field::Lower<Cow<'a, [u8]>> {
    type Error = alloc::Exhausted;

    fn try_from(name: Name<&'a [u8]>) -> Result<Self, Self::Error> {
        let bytes = name.0;
        if !bytes.iter().any(u8::is_ascii_uppercase) {
            return Ok(Self::admitted(Cow::Borrowed(bytes)));
        }
        Ok(Self::admitted(Cow::Owned(
            sealed::lower(name)?.into_bytes(),
        )))
    }
}

impl<Scope> Lower<Cow<'_, str>, Scope> {
    pub const CONTENT_TYPE: Self = Self::admitted(Cow::Borrowed(known::CONTENT_TYPE));
}

impl<'a> field::Lower<Cow<'a, str>> {
    pub fn try_name(name: Name<Cow<'a, str>>) -> Result<Self, alloc::Exhausted> {
        let text = name.0;
        if !text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return Ok(Self::admitted(text));
        }
        if let Some(name) = known::NAMES.get(text.as_bytes()) {
            return Ok(Self::admitted(Cow::Borrowed(name)));
        }
        let owned = match text {
            Cow::Borrowed(text) => sealed::lower(Name(text.as_bytes()))?,
            Cow::Owned(mut text) => {
                text.make_ascii_lowercase();
                text
            }
        };
        Ok(Self::admitted(Cow::Owned(owned)))
    }

    pub(crate) fn try_entry(entry: Entry<'_>) -> Result<Self, alloc::Exhausted> {
        let name = entry.name();
        Ok(Self::admitted(match known::NAMES.get(name) {
            Some(text) => Cow::Borrowed(text),
            None => Cow::Owned(sealed::lower(Name(name))?),
        }))
    }

    pub fn try_copy(name: &[u8]) -> Result<Self, storage::Error> {
        Ok(Self::admitted(Name::try_copy(name)?.0))
    }
}

impl<T: storage::Bytes, Scope> AsRef<[u8]> for Lower<T, Scope> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl<T: storage::Bytes> Lower<T, Application> {
    pub fn try_app(name: field::Lower<T>) -> Result<Self, headers::Error> {
        if name.borrow().is_managed() {
            return Err(headers::Error::Managed);
        }
        Ok(Self::admitted(name.0))
    }
}

impl<T> Lower<T, Application> {
    pub fn into_inner(self) -> field::Lower<T> {
        field::Lower::admitted(self.0)
    }
}

impl<'a> Lower<&'a [u8], Application> {
    pub const fn try_header(name: &'a [u8]) -> Result<Self, headers::Error> {
        let name = match field::Lower::try_bytes(name) {
            Ok(name) => name,
            Err(error) => return Err(headers::Error::Syntax(error)),
        };
        if name.is_managed() {
            return Err(headers::Error::Managed);
        }
        Ok(Self::admitted(name.0))
    }
}
