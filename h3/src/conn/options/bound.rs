use std::{alloc::LayoutError, num::TryFromIntError};

use o3::depot::{capacity, map, queue::group::capacity::Error};

#[derive(Clone, Debug)]
pub enum Bound {
    Wire,
    Depot(capacity::Error),
    Group(Error<2>),
    Map(map::Capacity),
    Layout(LayoutError),
    Integer(TryFromIntError),
}
