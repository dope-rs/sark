use crate::request;

/// what one name brought
#[derive(Debug, Default)]
pub enum Slot<T> {
    #[default]
    Free,
    Good(T),
    Wrong(request::Invalid),
}

impl<T> From<Result<T, request::Invalid>> for Slot<T> {
    #[inline(always)]
    fn from(value: Result<T, request::Invalid>) -> Self {
        match value {
            Ok(value) => Self::Good(value),
            Err(cause) => Self::Wrong(cause),
        }
    }
}

impl<T> Slot<T> {
    pub const fn is_free(&self) -> bool {
        matches!(self, Self::Free)
    }

    #[inline(always)]
    pub fn put(&mut self, value: Result<T, request::Invalid>) {
        *self = if self.is_free() {
            value.into()
        } else {
            Self::Wrong(request::Invalid::Twice)
        };
    }

    #[inline(always)]
    pub fn take<'a, M>(self) -> Result<T, request::Invalid>
    where
        T: request::Param<'a, M>,
    {
        match self {
            Self::Free => T::missing(),
            Self::Good(value) => Ok(value),
            Self::Wrong(cause) => Err(cause),
        }
    }
}
