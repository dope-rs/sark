mod bare;
mod heap;
mod mask;

pub(super) use bare::Bare;
pub(crate) use heap::Heap;
pub(crate) use mask::Mask;

const HIGH: u64 = u64::from_ne_bytes([128; 8]);
