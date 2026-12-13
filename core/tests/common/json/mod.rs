use o3::buffer::{
    resident,
    storage::{AllocError, Shared},
};
use sark_core::json::{
    Error,
    segment::{Decode, Decoder},
};

pub mod decode;
pub mod encode;
pub mod members;
pub mod nested;
pub mod schema;
pub mod segment;
pub mod sequence;
pub mod values;

#[derive(Debug)]
pub enum SplitError {
    Position { split: usize, len: usize },
    Allocation(AllocError),
    Decoder(Error),
}

pub trait Bytes {
    fn is_within(&self, owner: &[u8]) -> bool;
    fn segments(&self) -> impl ExactSizeIterator<Item = Result<Shared, AllocError>>;
    fn try_split<T: Decode>(&self, split: usize) -> Result<Decoder<'_, T>, SplitError>;
    fn scoped<'d>(
        &self,
        budget: resident::Budget<'d>,
    ) -> impl ExactSizeIterator<Item = Result<Shared<resident::State<'d>>, resident::AllocError>>;
}

impl Bytes for [u8] {
    fn is_within(&self, owner: &[u8]) -> bool {
        let base = owner.as_ptr().addr();
        let end = base + owner.len();
        let start = self.as_ptr().addr();
        base <= start && start + self.len() <= end
    }

    fn segments(&self) -> impl ExactSizeIterator<Item = Result<Shared, AllocError>> {
        self.chunks(1).map(Shared::try_copy)
    }

    fn scoped<'d>(
        &self,
        budget: resident::Budget<'d>,
    ) -> impl ExactSizeIterator<Item = Result<Shared<resident::State<'d>>, resident::AllocError>>
    {
        self.chunks(1).map(move |part| {
            resident::Exact::try_slices(budget, [part]).map(resident::Exact::into_shared)
        })
    }

    fn try_split<T: Decode>(&self, split: usize) -> Result<Decoder<'_, T>, SplitError> {
        let parts = self.split_at_checked(split).ok_or(SplitError::Position {
            split,
            len: self.len(),
        })?;
        let copy = |bytes| Shared::try_copy(bytes).map_err(SplitError::Allocation);
        match parts {
            ([], part) | (part, []) => Decoder::new([copy(part)?]),
            (first, last) => Decoder::new([copy(first)?, copy(last)?]),
        }
        .map_err(SplitError::Decoder)
    }
}
