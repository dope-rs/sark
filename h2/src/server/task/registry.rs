use std::{marker::PhantomData, num::NonZero, ops::ControlFlow};

use dope::core::driver::route::Identity;
use o3::depot::map::direct;

use crate::{
    frame::numbers,
    server::{Target, task},
    stream,
};

#[derive(Clone, Copy)]
pub(in crate::server::task) enum Error {
    Full,
    Occupied,
}

impl Error {
    pub(in crate::server::task) const fn code(self) -> numbers::ErrorCode {
        match self {
            Self::Full => numbers::ErrorCode::RefusedStream,
            Self::Occupied => numbers::ErrorCode::InternalError,
        }
    }
}

pub struct Table {
    remaining: u32,
}

impl Table {
    pub(in crate::server) fn new(cap: NonZero<u32>) -> Self {
        Self {
            remaining: cap.get(),
        }
    }

    pub(in crate::server::task) fn vacant<'a, T>(
        &'a mut self,
        index: &'a mut direct::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Result<Vacant<'a, T>, Error> {
        if self.remaining == 0 {
            return Err(Error::Full);
        }
        let index = index
            .select(stream)
            .ok()
            .and_then(ControlFlow::continue_value)
            .ok_or(Error::Occupied)?;
        Ok(Vacant {
            index,
            remaining: &mut self.remaining,
        })
    }

    pub(in crate::server::task) fn entry<'a, T>(
        &'a mut self,
        index: &'a mut direct::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Option<Entry<'a, T>> {
        Some(Entry {
            index: index.select(stream).ok()?.break_value()?,
            remaining: &mut self.remaining,
        })
    }

    pub(in crate::server) fn take_stream<'a, T>(
        &'a mut self,
        index: &'a mut direct::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Option<task::raw::Removed<'a, T>> {
        let task = index.select(stream).ok()?.break_value()?.remove();
        self.remaining += 1;
        Some(task::raw::Removed {
            task,
            borrow: PhantomData,
        })
    }
}

pub struct Entry<'a, T> {
    index: direct::Occupied<'a, stream::Key, T>,
    remaining: &'a mut u32,
}

impl<T> Entry<'_, T> {
    pub fn task(&self) -> &T {
        self.index.get()
    }

    pub fn discard(self) {
        self.index.discard();
        *self.remaining += 1;
    }
}

#[must_use = "a vacant H2 task admission is rolled back unless inserted"]
pub struct Vacant<'a, T> {
    index: direct::raw::Vacant<'a, stream::Key, T>,
    remaining: &'a mut u32,
}

impl<'a, T> Vacant<'a, T> {
    pub fn target<'d, ID: Identity>(&self) -> Target<'d, ID> {
        Target::new(self.index.key())
    }

    pub fn insert(self, task: T) -> Entry<'a, T> {
        let index = self.index.insert(task);
        *self.remaining -= 1;
        Entry {
            index,
            remaining: self.remaining,
        }
    }
}
