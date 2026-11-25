use o3::buffer::{bytes::window::Snapshot, storage, write::Sink as _};

use crate::pump;

pub const HEAD_CAPACITY: usize = 64 * 1024;

pub const BODY_CAPACITY: usize = 4 * 1024 * 1024;
pub type Buffer = Snapshot<BODY_CAPACITY>;

pub fn append(
    buffer: &mut Buffer,
    operation: pump::Operation,
    bytes: &[u8],
) -> Result<(), pump::Reject> {
    buffer
        .write_slice(bytes)
        .map_err(|cause| reject(operation, cause))
}

pub fn reject(operation: pump::Operation, error: storage::AllocError) -> pump::Reject {
    match error {
        storage::AllocError::Capacity(cause) => pump::Reject::Capacity { operation, cause },
        storage::AllocError::Exhausted(cause) => pump::Reject::Exhausted { operation, cause },
    }
}
