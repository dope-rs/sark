use o3::buffer::hold;
use sark_core::life::session;

pub trait Source<C: session::Storage, const OWNED: bool> {
    type Data: AsRef<[u8]>;

    fn into_data(self) -> Self::Data;

    fn try_own(data: Self::Data, store: &hold::Retention<C>) -> Result<C, hold::CopyError> {
        store.try_copy(data.as_ref())
    }
}

impl<'a, C: session::Storage, T: AsRef<[u8]> + ?Sized> Source<C, false> for &'a T {
    type Data = &'a [u8];

    fn into_data(self) -> Self::Data {
        self.as_ref()
    }
}

impl<'a, C: session::Storage, T: AsRef<[u8]> + ?Sized> Source<C, false> for &'a mut T {
    type Data = &'a [u8];

    fn into_data(self) -> Self::Data {
        T::as_ref(self)
    }
}

impl<C: session::Storage> Source<C, true> for C {
    type Data = C;

    fn into_data(self) -> Self::Data {
        self
    }

    fn try_own(data: C, _: &hold::Retention<C>) -> Result<C, hold::CopyError> {
        Ok(data)
    }
}
