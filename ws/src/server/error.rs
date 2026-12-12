use o3::{
    alloc,
    buffer::{storage, write::consume},
};

use crate::{frame, inbound};

#[derive(Debug)]
pub enum Error {
    Forbidden,
    Frame(inbound::Fault),
    Plan(frame::PlanError),
    Capacity(consume::Error),
    Allocate(storage::AllocError),
    Reserve(alloc::Error),
}

impl From<consume::Error> for Error {
    fn from(error: consume::Error) -> Self {
        Self::Capacity(error)
    }
}

impl From<frame::PlanError> for Error {
    fn from(error: frame::PlanError) -> Self {
        Self::Plan(error)
    }
}
