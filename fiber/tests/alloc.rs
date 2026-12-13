pub mod common;
mod monitor;
mod pool;
mod retain;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
