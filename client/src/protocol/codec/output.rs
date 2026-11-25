pub const DATA_LIMIT: usize = 16 * 1024;
pub const INFORMATIONAL_LIMIT: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Bound {
    bytes: usize,
}

impl Bound {
    pub const fn new(bytes: usize) -> Self {
        Self { bytes }
    }

    pub fn data_items(self) -> usize {
        self.bytes.div_ceil(DATA_LIMIT) * 2
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Completion {
    Pending,
    Complete,
}

const _: () = {
    assert!(core::mem::size_of::<Completion>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Completion>() == core::mem::align_of::<bool>());
};
