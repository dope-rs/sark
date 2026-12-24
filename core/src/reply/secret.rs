use crate::reply;
use std::fmt;

/// a value that nobody prints and no table of HTTP/2 keeps, so that the size of what follows does not tell of it
#[derive(Clone, Copy)]
pub struct Secret<V>(pub V);

impl<V: reply::Value> reply::Value for Secret<V> {
    const SECRET: bool = true;

    fn write(&self, out: &mut reply::Sheet<'_>) {
        self.0.write(out);
    }

    fn is_absent(&self) -> bool {
        self.0.is_absent()
    }
}

impl<V> fmt::Debug for Secret<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret")
    }
}
