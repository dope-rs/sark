use std::marker::PhantomData;
use o3::depot::map::direct;

use crate::stream;

mod error;
mod table;
mod vacant;

pub(in crate::server::task) use error::Error;
pub(in crate::server::task) use table::Table;
pub use vacant::Vacant;

pub(in crate::server::task) type Index<T> = direct::Table<stream::Key, T>;

pub struct Entry<'a, T> {
    index: direct::Occupied<'a, stream::Key, T>,
    remaining: &'a mut u32,
}

impl<T> Entry<'_, T> {
    pub fn task(&self) -> &T { self.index.get() }

    pub fn discard(self) {
        self.index.discard();
        *self.remaining += 1;
    }
}

pub struct Removed<'a, T> {
    task: T,
    borrow: PhantomData<&'a mut Table>,
}

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T { &self.task }
}
