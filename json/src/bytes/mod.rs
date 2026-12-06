use std::borrow;

pub(crate) mod sealed;

use o3::{buffer::storage, mem::Rejected};

/// JSON bytes that borrow the request when possible and own only decoded escapes.
#[repr(transparent)]
#[derive(Debug)]
pub struct Bytes<'req>(borrow::Cow<'req, [u8]>);

impl<'req> Bytes<'req> {
    #[must_use]
    pub fn borrowed(bytes: &'req [u8]) -> Self {
        Self(borrow::Cow::Borrowed(bytes))
    }

    #[must_use]
    pub fn owned(bytes: Vec<u8>) -> Self {
        Self(borrow::Cow::Owned(bytes))
    }

    /// Transfers owned bytes or copies a borrowed view, returning the input on failure.
    pub fn try_share(mut self) -> Result<storage::Shared, Rejected<Self, storage::AllocError>> {
        let result = match &mut self.0 {
            borrow::Cow::Borrowed(bytes) => storage::Shared::try_copy(bytes),
            borrow::Cow::Owned(bytes) => {
                storage::Shared::try_from(bytes).map_err(storage::AllocError::Exhausted)
            }
        };
        result.map_err(|error| Rejected::new(self, error))
    }
}

impl AsRef<[u8]> for Bytes<'_> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}
