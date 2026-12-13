use std::mem;

use dope_quic::wire::{stream::Id, varint::VarInt};
use o3::{
    alloc,
    depot::capacity::Full,
    depot::map::{
        self,
        keyed::{self, inline},
    },
};
use sark_http::payload::response::Method;

use crate::qpack::identity::Identity;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Unpermitted {
        push_id: u64,
        maximum: Option<u64>,
    },
    Unknown {
        push_id: u64,
    },
    Duplicate {
        push_id: u64,
    },
    Mismatch {
        push_id: u64,
    },
    GoAway {
        push_id: u64,
        cutoff: u64,
    },
    Capacity {
        push_id: u64,
        capacity: usize,
    },
    Storage {
        retained: usize,
        additional: usize,
        limit: usize,
    },
    Allocation(alloc::Error),
}

/// Lifetime push IDs: published promises on servers, promised or received IDs on clients.
pub(in crate::conn) struct History {
    plan: map::Plan,
    entries: Option<Table>,
    retained: usize,
    limit: usize,
}

struct Entry {
    id: u64,
    stream: Option<Id>,
    fields: Option<(Identity, Method)>,
}

struct Body {
    stream: Option<Id>,
    fields: Option<(Identity, Method)>,
}

type Table = inline::Table<Entry, Box<[Option<Entry>]>>;

impl keyed::Probe<Entry> for u64 {
    fn hash(self) -> u64 {
        self
    }

    fn same(self, item: &Entry) -> Option<&Entry> {
        (item.id == self).then_some(item)
    }
}

impl keyed::Key<Entry> for u64 {
    type Rest = Body;

    fn make(self, rest: Body) -> Entry {
        Entry {
            id: self,
            stream: rest.stream,
            fields: rest.fields,
        }
    }
}

impl keyed::Cell for Entry {
    fn home(&self) -> u64 {
        self.id
    }
}

impl Entry {
    fn method(&self) -> Option<Method> {
        Some(self.fields.as_ref()?.1)
    }
}

impl History {
    pub(in crate::conn) const fn new(plan: map::Plan, limit: usize) -> Self {
        Self {
            plan,
            entries: None,
            retained: 0,
            limit,
        }
    }

    pub(in crate::conn) fn contains(&self, id: u64) -> bool {
        self.entries
            .as_ref()
            .is_some_and(|entries| entries.get(id).is_some())
    }

    pub(in crate::conn) fn receive(
        &mut self,
        id: VarInt,
        stream: Id,
    ) -> Result<Option<Method>, Error> {
        let id = id.get();
        match entry(&mut self.entries, self.plan, id)? {
            map::Entry::Occupied(entry) => {
                let entry = entry.detach();
                if entry.stream.is_some() {
                    return Err(Error::Duplicate { push_id: id });
                }
                entry.stream = Some(stream);
                Ok(entry.method())
            }
            map::Entry::Vacant(slot) => {
                slot.insert(Body {
                    stream: Some(stream),
                    fields: None,
                });
                Ok(None)
            }
        }
    }

    pub(in crate::conn) fn method(&self, id: u64) -> Option<Method> {
        self.entries.as_ref()?.get(id)?.method()
    }

    pub(crate) const fn limit(&self) -> usize {
        self.limit
    }

    pub(in crate::conn) fn prepare(
        &mut self,
        id: VarInt,
        fields: Identity,
        method: Method,
    ) -> Result<Option<Prepared<'_>>, Error> {
        let fields = (fields, method);
        let id = id.get();
        let slot = entry(&mut self.entries, self.plan, id)?;
        if let map::Entry::Occupied(entry) = &slot
            && let Some(prior) = &entry.get().fields
        {
            if *prior != fields {
                return Err(Error::Mismatch { push_id: id });
            }
            return Ok(None);
        }
        let bytes = fields.0.capacity();
        let next = self
            .retained
            .checked_add(bytes)
            .filter(|&size| size <= self.limit)
            .ok_or(Error::Storage {
                retained: self.retained,
                additional: bytes,
                limit: self.limit,
            })?;
        Ok(Some(Prepared {
            slot,
            fields,
            retained: &mut self.retained,
            next,
        }))
    }
}

type Slot<'a> = map::Entry<inline::Occupied<'a, Entry>, inline::Vacant<'a, Entry, u64>>;

/// Admission to install fields in an empty or vacant push entry.
pub(in crate::conn) struct Prepared<'a> {
    slot: Slot<'a>,
    fields: (Identity, Method),
    retained: &'a mut usize,
    next: usize,
}

impl Prepared<'_> {
    pub(in crate::conn) fn commit(self) -> Option<Id> {
        let wake = match self.slot {
            map::Entry::Occupied(entry) => {
                let entry = entry.detach();
                mem::forget(entry.fields.replace(self.fields));
                entry.stream
            }
            map::Entry::Vacant(slot) => {
                slot.insert(Body {
                    stream: None,
                    fields: Some(self.fields),
                });
                None
            }
        };
        *self.retained = self.next;
        wake
    }
}

fn entry(store: &mut Option<Table>, plan: map::Plan, id: u64) -> Result<Slot<'_>, Error> {
    let entries = match store {
        Some(entries) => entries,
        empty @ None => empty.insert(Table::try_new(plan).map_err(Error::Allocation)?),
    };
    entries.entry(id).map_err(|Full| Error::Capacity {
        push_id: id,
        capacity: plan.capacity().get(),
    })
}

pub(in crate::conn) fn check(id: u64, maximum: Option<u64>) -> Result<(), Error> {
    if maximum.is_some_and(|maximum| id <= maximum) {
        Ok(())
    } else {
        Err(Error::Unpermitted {
            push_id: id,
            maximum,
        })
    }
}

const _: () = assert!(size_of::<History>() == size_of::<[usize; 6]>());
