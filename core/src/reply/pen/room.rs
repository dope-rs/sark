use crate::reply;
use dope::queue;
use dope_manifold::io;

/// where an answer goes, opened once, with the length if known
pub trait Room<'r> {
    /// a sheet for at most `most` bytes, `usize::MAX` if nobody knows
    fn open(self, most: usize) -> reply::Sheet<'r>;
}

impl<'r, 'w, O: io::Out<'w, reply::Load>> Room<'r> for &'r mut O {
    fn open(self, most: usize) -> reply::Sheet<'r> {
        self.near(most).into()
    }
}

impl<'r> Room<'r> for queue::Space<'r> {
    fn open(self, _: usize) -> reply::Sheet<'r> {
        self.into()
    }
}

impl<'r> Room<'r> for reply::Sheet<'r> {
    fn open(self, _: usize) -> Self {
        self
    }
}
