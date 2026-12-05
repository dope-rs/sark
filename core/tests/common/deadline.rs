use o3::depot::arena::{
    hash::runtime::Domain,
    slab::key::{Generation, Handle, Parts},
};
use sark_core::deadline::config::Window;
use std::ops::Add;

#[derive(Clone, Copy)]
pub struct Seconds(pub u64);

impl Add<Window> for Seconds {
    type Output = u64;

    fn add(self, window: Window) -> Self::Output {
        self.0.saturating_add(window.0.get().as_secs())
    }
}

pub enum Slots {}

impl Slots {
    pub fn key(index: u32) -> Handle<Domain<Self>> {
        Handle::from_parts(Parts::new(index, Generation::MIN))
    }
}
