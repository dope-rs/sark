use std::{alloc::LayoutError, num::TryFromIntError};

use o3::depot::{capacity, queue::group::capacity::Error};

#[derive(Clone, Debug)]
pub enum Cause {
    Wire,
    Depot(capacity::Error),
    Group(Error<2>),
    Layout(LayoutError),
    Integer(TryFromIntError),
}
