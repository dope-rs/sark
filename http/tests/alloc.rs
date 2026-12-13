mod buffer;
pub mod common;
mod output;
mod parse;
mod table;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
