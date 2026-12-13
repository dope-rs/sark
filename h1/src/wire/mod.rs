use o3::{
    buffer::{storage, write::consume},
    mem::rc,
};
use storage::range;
pub mod body;
mod failure;
pub mod head;
pub mod output;
pub mod parsing;
pub mod read;
pub mod recv;
pub mod response;

pub use failure::Failure;

#[derive(Debug)]
pub enum InputError {
    Range(range::Error),
    Storage(storage::AllocError),
    Share(rc::Error),
}

impl From<consume::Error> for InputError {
    fn from(error: consume::Error) -> Self {
        let (required, len) = error.into_parts();
        Self::Range(range::Error::new(0..required.get(), len))
    }
}
