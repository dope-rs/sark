mod buffer;
pub mod common;
mod decode;
mod input;
mod output;
mod retain;
mod schedule;
mod table;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
