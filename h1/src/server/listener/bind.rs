//! Linear H1 application binding after listener validation.

use o3::alloc;

use crate::server::deadline;

#[derive(Clone, Copy, Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Deadline(deadline::BindError),
}
