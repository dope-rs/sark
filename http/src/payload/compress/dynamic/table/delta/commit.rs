use crate::payload::compress::dynamic::{Field, table::delta};

/// Retains the original transaction owner until commit or rollback.
pub struct Commit<T: delta::raw::Source> {
    pub(super) owner: T,
}

const _: () = assert!(size_of::<Commit<delta::Borrow<'_>>>() == 2 * size_of::<usize>());

impl<T: delta::raw::Source> Commit<T> {
    pub fn fields(&self) -> impl DoubleEndedIterator<Item = Field<'_>> {
        self.owner.parts().1.iter().map(|item| item.0)
    }

    pub fn apply(mut self) -> T {
        // SAFETY: finish retained this exact pair, excluding intervening access.
        unsafe { delta::raw::apply(&mut self.owner) };
        self.owner
    }

    pub fn rollback(mut self) -> T {
        self.owner.parts_mut().1.clear();
        self.owner
    }
}
