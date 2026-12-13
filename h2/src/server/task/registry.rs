use crate::{
    conn::Binding,
    server::{
        Target,
        task::{Pool, WORK_LANES, run},
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use dope_fiber::task::storage::{Scope, fixed};
use o3::{
    base::num::Epoch,
    depot::{
        arena::slab::external,
        map::{
            self,
            keyed::exact::{self, phase},
        },
    },
};
use sark_core::{
    body::credit,
    life::{self, exchange, session::report::Close},
    manifold::task::Storage,
};
use std::{marker::PhantomData, num::NonZero, pin::Pin};

pub struct Table {
    remaining: u32,
}

impl Table {
    pub fn new(cap: NonZero<u32>) -> Self {
        Self {
            remaining: cap.get(),
        }
    }

    pub fn close<'d, ID, R, O: credit::Origin, M>(
        &mut self,
        mut router: Pin<&mut R>,
        index: &mut exact::Table<crate::Key, R::Task>,
        requests: &mut run::Book<'_, R::Incoming<O>, O, WORK_LANES>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        mut close: Option<&mut Close>,
    ) where
        ID: Identity + 'd,
        R: run::Worker<'d, ID>,
        M: life::Mode<conn::Id<'d, ID>, crate::Key>,
    {
        if !index.is_empty() {
            let mut range = 0..index.limit();
            while let Some(entry) = index.scan(&mut range) {
                let key = entry.key();
                let task = self.removed(entry.into_inner());
                R::cancel(router.as_mut(), task, exchange::Id::new(owner, key), mode);
                if !requests.requests.contains(key) {
                    if let Some(report) = &mut close {
                        report.exchanges += 1;
                    }
                    exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
                }
            }
        }
    }

    pub(in crate::server::task) fn vacant<'a, T>(
        &'a mut self,
        index: &'a mut exact::Table<crate::Key, T>,
        stream: crate::Key,
    ) -> Result<Vacant<'a, T>, Binding> {
        if self.remaining == 0 {
            return Err(Binding::Full);
        }
        match index.entry(stream) {
            Ok(map::Entry::Vacant(index)) => Ok(Vacant {
                index,
                remaining: &mut self.remaining,
            }),
            Ok(map::Entry::Occupied(_)) => Err(Binding::Bound),
            Err(exact::Refusal::Held { .. }) => Err(Binding::Held),
            Err(exact::Refusal::Outside { .. }) => Err(Binding::Outside),
        }
    }

    pub(in crate::server::task) fn entry<'a, T>(
        &'a mut self,
        index: &'a mut exact::Table<crate::Key, T>,
        stream: crate::Key,
    ) -> Option<Entry<'a, T>> {
        Some(Entry {
            index: index.occupied(stream)?,
            remaining: &mut self.remaining,
        })
    }

    pub fn take_stream<'a, T>(
        &'a mut self,
        index: &mut exact::Table<crate::Key, T>,
        stream: crate::Key,
    ) -> Option<Removed<'a, T>> {
        Some(self.removed(index.occupied(stream)?.into_inner()))
    }

    fn removed<T>(&mut self, task: T) -> Removed<'_, T> {
        self.remaining += 1;
        Removed(task, PhantomData)
    }
}

pub struct Removed<'a, T>(T, PhantomData<&'a mut Table>);

impl<T> Removed<'_, T> {
    pub fn task(&self) -> &T {
        &self.0
    }
}

#[derive(Debug)]
struct Stale;

impl<'brand, 'd, ID: Identity + 'd> Removed<'_, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>> {
    pub fn cancel<Flat: Storage<'d>, M: life::Mode<conn::Id<'d, ID>, crate::Key>>(
        self,
        mut entries: Scope<'brand, Pin<&mut Pool<'d, Flat, ID>>>,
        quotas: &mut Flat::Quotas,
        call: exchange::Id<conn::Id<'d, ID>, crate::Key>,
        mode: &mut M,
    ) {
        let Some(entry) = entries.entry(&self.0) else {
            mode.diagnostic(&(call.stream(), Stale));
            return;
        };
        if Flat::cancel(entry, quotas).report.is_pending() {
            mode.observe(life::Event::TaskCancelled(call));
        }
    }
}

pub struct Entry<'a, T> {
    index: exact::Slot<'a, crate::Key, T, (), phase::Occupied>,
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
    index: exact::Slot<'a, crate::Key, T, (), phase::Vacant>,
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
