use std::num::NonZero;

mod headers;
pub mod raw;
mod writer;

pub use headers::Headers;
pub use writer::Writer;

#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct Limit(NonZero<usize>);

impl Limit {
    pub const MAX: Self = Self(NonZero::<usize>::MAX);
    pub const QUANTUM: Self = Self(NonZero::<usize>::MIN.saturating_add(64 * 1024 - 1));

    const fn get(self) -> usize {
        self.0.get()
    }
}

const _: () = {
    assert!(size_of::<Limit>() == size_of::<usize>());
    assert!(size_of::<Option<Limit>>() == size_of::<usize>());
};
