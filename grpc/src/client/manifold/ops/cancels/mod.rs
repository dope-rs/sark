use dope::{
    core::driver::{route::Identity, schedule::ready},
    manifold::client::conn,
};
use o3::{
    alloc::{self, BoxSliceExt as _},
    depot::{self, arena::linked::fifo::ends},
    mem,
};
use sark_h2::stream;
use std::{
    cell::{Cell, UnsafeCell},
    mem::MaybeUninit,
    ptr::NonNull,
};

use crate::client::receive;

pub(in crate::client::manifold) mod sealed;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Unary(receive::UnaryKey),
    Stream(receive::StreamKey),
    Call(stream::Key),
}

impl From<(stream::Key, receive::UnaryKey)> for Key {
    fn from((_, key): (stream::Key, receive::UnaryKey)) -> Self {
        Self::Unary(key)
    }
}

impl From<(stream::Key, receive::StreamKey)> for Key {
    fn from((_, key): (stream::Key, receive::StreamKey)) -> Self {
        Self::Stream(key)
    }
}

impl From<(stream::Key, ())> for Key {
    fn from((key, ()): (stream::Key, ())) -> Self {
        Self::Call(key)
    }
}

impl Key {
    fn index(self, offset: usize, claims: usize) -> usize {
        match self {
            Self::Unary(key) => key.slot().index(),
            Self::Stream(key) => key.slot(offset).index(),
            Self::Call(key) => claims + depot::raw::Key::index(key),
        }
    }
}

/// The native empty-front result, consumed before another queue operation.
pub(in crate::client::manifold) struct Empty<'a, 'd, ID: Identity>(&'a Queue<'d, ID>);

pub(in crate::client::manifold) struct Queue<'d, ID: Identity> {
    entries: Box<[Entry<'d, ID>]>,
    offset: usize,
    claims: usize,
    ends: ends::Cell<Option<NonNull<Entry<'d, ID>>>>,
    pub(in crate::client::manifold) ready: Cell<Option<ready::Target<'d>>>,
}

impl<'d, ID: Identity> Queue<'d, ID> {
    pub(in crate::client::manifold) fn try_new(
        claims: usize,
        calls: usize,
        offset: usize,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: Box::try_init(
                claims.checked_add(calls).ok_or(alloc::Error::Overflow)?,
                Entry::new,
            )?,
            offset,
            claims,
            ends: ends::Cell::empty(),
            ready: Cell::new(None),
        })
    }

    pub(in crate::client::manifold) fn ready(&self, ready: ready::Target<'d>) {
        self.ready.set(Some(ready));
    }
}

struct Entry<'d, ID: Identity> {
    owner: Cell<MaybeUninit<(conn::Id<'d, ID>, Key)>>,
    stream: UnsafeCell<mem::raw::Storage<stream::Key>>,
    next: Cell<Option<NonNull<Self>>>,
}

impl<ID: Identity> Entry<'_, ID> {
    fn new() -> Self {
        Self {
            owner: Cell::new(MaybeUninit::uninit()),
            stream: UnsafeCell::new(mem::raw::Storage::new(())),
            next: Cell::new(None),
        }
    }
}

const _: () =
    assert!(std::mem::size_of::<Entry<'static, dope::core::driver::route::KeyTag<0>>>() <= 80);
