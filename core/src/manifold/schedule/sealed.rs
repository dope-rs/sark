use o3::depot::{capacity, queue::indexed::lanes};

use crate::manifold;

pub trait Sealed: Copy {
    type Usage;

    fn usage<K: manifold::Key, T, const N: usize, S>(
        self,
        rows: &lanes::Table<K, T, N, S>,
    ) -> Self::Usage;
}

impl Sealed for () {
    type Usage = Self;

    fn usage<K: manifold::Key, T, const N: usize, S>(
        self,
        _: &lanes::Table<K, T, N, S>,
    ) -> Self::Usage {
        self
    }
}

impl Sealed for capacity::Count {
    type Usage = (usize, usize);

    fn usage<K: manifold::Key, T, const N: usize, S>(
        self,
        rows: &lanes::Table<K, T, N, S>,
    ) -> Self::Usage {
        (rows.len(), self.get())
    }
}
