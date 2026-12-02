use dope::core::driver::route::Identity;
use o3::depot::map::direct;

use crate::{server::Target, stream};

#[must_use = "a vacant H2 task admission is rolled back unless inserted"]
pub struct Vacant<'a, T> {
    index: direct::raw::Vacant<'a, stream::Key, T>,
    remaining: &'a mut u32,
}

impl<'a, T> Vacant<'a, T> {
    pub(in crate::server::task) fn new(
        index: direct::raw::Vacant<'a, stream::Key, T>,
        remaining: &'a mut u32,
    ) -> Self {
        Self { index, remaining }
    }

    pub fn target<'d, ID: Identity>(&self) -> Target<'d, ID> {
        Target::new(self.index.key())
    }

    pub fn insert(self, task: T) -> super::Entry<'a, T> {
        let index = self.index.insert(task);
        *self.remaining -= 1;
        super::Entry {
            index,
            remaining: self.remaining,
        }
    }
}
