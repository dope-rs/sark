use std::{borrow::Cow, marker::PhantomData};

use o3::alloc;

use crate::http::{
    field::{Error, Name, head::known, storage},
    h1::field::Entry,
    payload::response::headers::{self, Application},
};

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

impl<T: storage::Bytes, Scope> Lower<T, Scope> {
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn borrow(&self) -> Lower<&[u8], Scope> {
        Lower::admitted(self.0.as_bytes())
    }
}

impl<T, Scope> Lower<T, Scope> {
    pub(in super::super) const fn admitted(owner: T) -> Self {
        Self(owner, PhantomData)
    }
}

impl<'a> Lower<&'a [u8]> {
    pub const fn try_bytes(name: &'a [u8]) -> Result<Self, Error> {
        const LOWER: u128 = super::TOKEN & !(((1 << 26) - 1) << b'A');
        match super::ascii::<LOWER>(name) {
            Ok(_) => Ok(Self::admitted(name)),
            Err(cause) => Err(cause),
        }
    }

    pub const fn try_dotted(name: &'a [u8]) -> Result<Self, Error> {
        const SET: u128 =
            ((1 << 26) - 1) << b'a' | ((1 << 10) - 1) << b'0' | 1 << b'_' | 1 << b'-' | 1 << b'.';
        match super::ascii::<SET>(name) {
            Ok(_) => Ok(Self::admitted(name)),
            Err(cause) => Err(cause),
        }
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

impl<'a> TryFrom<Name<&'a str>> for Lower<Cow<'a, [u8]>> {
    type Error = alloc::Exhausted;

    fn try_from(name: Name<&'a str>) -> Result<Self, Self::Error> {
        let bytes = name.get();
        if !bytes.iter().any(u8::is_ascii_uppercase) {
            return Ok(Self::admitted(Cow::Borrowed(bytes)));
        }
        Ok(Self::admitted(Cow::Owned(
            alloc::Global.try_lower_u8(bytes)?,
        )))
    }
}

impl Lower<Cow<'_, [u8]>> {
    pub(in crate::http) fn try_entry(entry: Entry<'_>) -> Result<Self, alloc::Exhausted> {
        let name = entry.name();
        Ok(Self::admitted(match known::NAMES.get(name) {
            Some(text) => Cow::Borrowed(text.as_bytes()),
            None => Cow::Owned(alloc::Global.try_lower_u8(name)?),
        }))
    }

    pub fn try_copy(name: &[u8]) -> Result<Self, storage::Error> {
        Ok(Self::admitted(match Name::try_copy(name)?.0 {
            Cow::Borrowed(text) => Cow::Borrowed(text.as_bytes()),
            Cow::Owned(text) => Cow::Owned(text.into_bytes()),
        }))
    }
}

impl<T: storage::Bytes, Scope> AsRef<[u8]> for Lower<T, Scope> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl<T> Lower<T, Application> {
    pub fn into_inner(self) -> Lower<T> {
        Lower::admitted(self.0)
    }
}

impl<'a> Lower<&'a [u8], Application> {
    pub const fn try_header(name: &'a [u8]) -> Result<Self, headers::Error> {
        let name = match Lower::try_bytes(name) {
            Ok(name) => name,
            Err(error) => return Err(headers::Error::Syntax(error)),
        };
        if name.is_managed() {
            return Err(headers::Error::Managed);
        }
        Ok(Self::admitted(name.0))
    }
}
