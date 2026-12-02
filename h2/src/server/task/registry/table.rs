use std::{marker::PhantomData, num::NonZero};

use super::{Entry, Error, Index, Removed, Vacant};
use crate::stream;

pub struct Table {
    remaining: u32,
}

impl Table {
    pub(in crate::server::task) fn new(cap: NonZero<u32>) -> Self {
        Self { remaining: cap.get() }
    }

    pub(in crate::server::task) fn vacant<'a, T>(
        &'a mut self, index: &'a mut Index<T>, stream: stream::Key,
    ) -> Result<Vacant<'a, T>, Error> {
        if self.remaining == 0 { return Err(Error::Full); }
        let index = index.select(stream).ok().and_then(std::ops::ControlFlow::continue_value).ok_or(Error::Occupied)?;
        Ok(Vacant::new(index, &mut self.remaining))
    }

    pub(in crate::server::task) fn entry<'a, T>(
        &'a mut self, index: &'a mut Index<T>, stream: stream::Key,
    ) -> Option<Entry<'a, T>> {
        Some(Entry { index: index.select(stream).ok()?.break_value()?, remaining: &mut self.remaining })
    }

    pub(in crate::server::task) fn take_stream<'a, T>(
        &'a mut self, index: &'a mut Index<T>, stream: stream::Key,
    ) -> Option<Removed<'a, T>> {
        let task = index.select(stream).ok()?.break_value()?.remove();
        self.remaining += 1;
        Some(Removed { task, borrow: PhantomData })
    }
}
