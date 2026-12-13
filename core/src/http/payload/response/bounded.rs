use crate::http::payload::response::encoded;

pub trait Body: Sized {
    fn prepare(self) -> impl encoded::Prepared;
}
