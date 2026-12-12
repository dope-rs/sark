pub mod raw;

use std::{marker::PhantomData, num::NonZero, pin::Pin};

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::map::{
    self,
    keyed::exact::{self, phase},
};
use sark_core::life::{self, exchange};

use crate::{
    frame::numbers,
    server::{Target, task},
    stream,
};

#[derive(Clone, Copy)]
pub(in crate::server::task) enum Error {
    Full,
    Bound,
    Held,
    Outside,
}

impl Error {
    pub(in crate::server::task) const fn code(self) -> numbers::ErrorCode {
        match self {
            Self::Full => numbers::ErrorCode::RefusedStream,
            Self::Bound | Self::Held | Self::Outside => numbers::ErrorCode::InternalError,
        }
    }
}

pub struct Table {
    remaining: u32,
}

impl Table {
    pub fn new(cap: NonZero<u32>) -> Self {
        Self {
            remaining: cap.get(),
        }
    }

    pub fn close<'d, ID, R, M>(
        &mut self,
        mut router: Pin<&mut R>,
        index: &mut exact::Table<stream::Key, R::Task>,
        requests: &mut task::raw::Requests<R::Incoming, 9>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        ID: Identity + 'd,
        R: task::raw::Worker<'d, ID>,
        M: life::Mode<conn::Id<'d, ID>, stream::Key>,
    {
        if !index.is_empty() {
            for at in 0..index.limit() {
                let Some(entry) = index.at(at) else {
                    continue;
                };
                let key = entry.key();
                let task = self.removed(entry.into_inner());
                R::cancel(router.as_mut(), task, exchange::Id::new(owner, key), mode);
                if !requests.requests.contains(key) {
                    exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
                }
            }
        }
    }

    pub(in crate::server::task) fn vacant<'a, T>(
        &'a mut self,
        index: &'a mut exact::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Result<Vacant<'a, T>, Error> {
        if self.remaining == 0 {
            return Err(Error::Full);
        }
        match index.entry(stream) {
            Ok(map::Entry::Vacant(index)) => Ok(Vacant {
                index,
                remaining: &mut self.remaining,
            }),
            Ok(map::Entry::Occupied(_)) => Err(Error::Bound),
            Err(exact::Refusal::Held { .. }) => Err(Error::Held),
            Err(exact::Refusal::Outside { .. }) => Err(Error::Outside),
        }
    }

    pub(in crate::server::task) fn entry<'a, T>(
        &'a mut self,
        index: &'a mut exact::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Option<Entry<'a, T>> {
        Some(Entry {
            index: index.occupied(stream)?,
            remaining: &mut self.remaining,
        })
    }

    pub fn take_stream<'a, T>(
        &'a mut self,
        index: &mut exact::Table<stream::Key, T>,
        stream: stream::Key,
    ) -> Option<raw::Removed<'a, T>> {
        Some(self.removed(index.occupied(stream)?.into_inner()))
    }

    fn removed<T>(&mut self, task: T) -> raw::Removed<'_, T> {
        self.remaining += 1;
        raw::Removed {
            task,
            borrow: PhantomData,
        }
    }
}

pub struct Entry<'a, T> {
    index: exact::Seat<'a, stream::Key, T, (), phase::Occupied>,
    remaining: &'a mut u32,
}

impl<T> Entry<'_, T> {
    pub fn task(&self) -> &T {
        self.index.get()
    }

    pub fn discard(self) {
        drop(self.index.into_inner());
        *self.remaining += 1;
    }
}

#[must_use = "a vacant H2 task admission is rolled back unless inserted"]
pub struct Vacant<'a, T> {
    index: exact::Seat<'a, stream::Key, T, (), phase::Vacant>,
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
