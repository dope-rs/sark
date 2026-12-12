use o3::{
    alloc,
    depot::{arena::slab::key, capacity, map},
};
use sark_core::manifold::{
    self,
    schedule::{Activation, Block, Insert, Records, Runtime},
};

use crate::common::schedule::turns::Blocked;

pub trait TryInsert<K, T, B> {
    fn try_insert(&mut self, stream: K, value: T, next: Activation<B>) -> Result<(), Insert<K, T>>;
}

impl<K: manifold::raw::Key, T, B: Block, const N: usize> TryInsert<K, T, B>
    for Runtime<K, T, B, N>
{
    fn try_insert(&mut self, stream: K, value: T, next: Activation<B>) -> Result<(), Insert<K, T>> {
        let (vacant, value) = Records::try_vacant(self, stream, value)?;
        vacant.insert(value);
        if let Some(mut entry) = self.entry(stream) {
            entry.activate(next);
        }
        Ok(())
    }
}

pub trait Bounded: Sized {
    fn try_new() -> Result<Self, alloc::Error>;
}

impl<T> Bounded for Runtime<key::Handle, T, Blocked> {
    fn try_new() -> Result<Self, alloc::Error> {
        Self::try_bounded(map::Plan::fixed::<4>(), capacity::Count::new(1))
    }
}

pub trait Handle {
    fn key(index: u32) -> Self;
}

impl Handle for key::Handle {
    fn key(index: u32) -> Self {
        Self::from_parts(key::Parts::new(index, key::Generation::MIN))
    }
}
