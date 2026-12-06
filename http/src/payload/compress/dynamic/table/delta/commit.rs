use crate::payload::compress::dynamic::{
    Field,
    table::{self, delta},
};

/// Retains the original transaction owner until commit or rollback.
pub struct Commit<T: delta::raw::Source> {
    pub(super) owner: T,
}

const _: () = assert!(size_of::<Commit<delta::Borrow<'_>>>() == 2 * size_of::<usize>());

impl<T: delta::raw::Source> Commit<T> {
    pub fn fields(&self) -> impl DoubleEndedIterator<Item = Field<'_>> {
        delta::raw::iter(self.owner.parts().1).map(|item| item.0)
    }

    pub fn apply(mut self) -> T {
        let (table, pending) = self.owner.parts_mut();
        for (field, digest, size) in delta::raw::iter(pending) {
            table::Input {
                table,
                field,
                digest,
                size,
            }
            .insert();
        }
        self.owner
    }

    pub fn rollback(mut self) -> T {
        self.owner.parts_mut().1.clear();
        self.owner
    }
}
