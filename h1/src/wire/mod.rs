use o3::{buffer::storage, mem::rc};
use storage::range;
pub mod body;
mod failure;
pub mod head;
pub mod output;
pub mod parsing;
pub mod raw;
pub mod recv;
pub mod response;

pub use failure::Failure;

#[derive(Debug)]
pub enum InputError {
    Range(range::Error),
    Storage(storage::AllocError),
    Share(rc::Error),
}
