use crate::payload::response::encoded;

pub trait Body: Sized {
    fn prepare(self) -> impl encoded::raw::Prepared;
}
