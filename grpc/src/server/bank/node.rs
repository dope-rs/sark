use crate::server::config;
use o3::depot::index::set;
use std::{cell, ptr};

pub(in crate::server) struct Node {
    pub(in crate::server) value: set::State<config::Call, usize, 3>,
    pub(super) next: cell::Cell<Option<ptr::NonNull<Node>>>,
}
